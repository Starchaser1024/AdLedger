package com.adledger.application.billing;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.BillingMode;
import com.adledger.domain.CampaignStatus;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.config.InfraConfig;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

@Service
public class RealtimeBillingEngine {

    private static final Logger log = LoggerFactory.getLogger(RealtimeBillingEngine.class);
    private static final long DEDUP_TTL_SECONDS = 172_800L;

    public record BillingDecision(
            boolean accepted,
            String code,
            String path,
            long chargedOrReservedMicros
    ) {}

    private static final class LeaseBucket {
        final long advertiserId;
        final long campaignId;
        final LocalDate bizDate;
        final AtomicLong remainingMicros = new AtomicLong(0L);
        final ReentrantLock refillLock = new ReentrantLock();

        LeaseBucket(long advertiserId, long campaignId, LocalDate bizDate) {
            this.advertiserId = advertiserId;
            this.campaignId = campaignId;
            this.bizDate = bizDate;
        }
    }

    private final AdLedgerProperties props;
    private final CampaignStatusCache statusCache;
    private final CampaignBudgetService campaignBudgetService;
    private final AccountLedgerService accountLedgerService;
    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> acquireLeaseOrDeductScript;
    private final DefaultRedisScript<Long> releaseLeaseScript;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AdLedgerMetrics metrics;
    private final ObjectMapper objectMapper;

    private final ConcurrentHashMap<String, LeaseBucket> leaseBuckets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicLong> emergencyFallbackUsed = new ConcurrentHashMap<>();
    private final Cache<String, Boolean> localEventDedup = Caffeine.newBuilder()
            .maximumSize(200_000)
            .expireAfterWrite(Duration.ofMinutes(15))
            .build();

    // Fault injection toggle for testing Sentinel circuit-breaker fallback when Redis goes down
    private volatile boolean simulateRedisOutage = false;

    public RealtimeBillingEngine(AdLedgerProperties props,
                                 CampaignStatusCache statusCache,
                                 CampaignBudgetService campaignBudgetService,
                                 AccountLedgerService accountLedgerService,
                                 StringRedisTemplate redisTemplate,
                                 @SuppressWarnings("rawtypes") DefaultRedisScript<List> acquireLeaseOrDeductScript,
                                 DefaultRedisScript<Long> releaseLeaseScript,
                                 KafkaTemplate<String, String> kafkaTemplate,
                                 AdLedgerMetrics metrics,
                                 ObjectMapper objectMapper) {
        this.props = props;
        this.statusCache = statusCache;
        this.campaignBudgetService = campaignBudgetService;
        this.accountLedgerService = accountLedgerService;
        this.redisTemplate = redisTemplate;
        this.acquireLeaseOrDeductScript = acquireLeaseOrDeductScript;
        this.releaseLeaseScript = releaseLeaseScript;
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    public void setSimulateRedisOutage(boolean simulateRedisOutage) {
        this.simulateRedisOutage = simulateRedisOutage;
    }

    public BillingDecision processBillingEvent(String eventId, long campaignId, String eventType,
                                               Long overrideCostMicros, LocalDate bizDate, BillingMode mode) {
        LocalDate effectiveDate = (bizDate != null) ? bizDate : LocalDate.now();
        try (Entry ignored = SphU.entry(InfraConfig.SENTINEL_BILLING_RESOURCE)) {
            CampaignStatusCache.CampaignSnapshot camp = statusCache.getCampaign(campaignId);
            if (camp == null) {
                metrics.recordBillingRequest(mode.name(), "NOT_FOUND");
                return new BillingDecision(false, "CAMPAIGN_NOT_FOUND", "CACHE", 0L);
            }
            if (!CampaignStatus.ACTIVE.name().equals(camp.status())) {
                metrics.recordBillingRequest(mode.name(), "REJECTED_INACTIVE");
                return new BillingDecision(false, camp.status(), "L1_CACHE_FAST_REJECT", 0L);
            }

            long costMicros = (overrideCostMicros != null && overrideCostMicros > 0)
                    ? overrideCostMicros : camp.bidPriceMicros();

            return switch (mode) {
                case V1_MYSQL_LOCK -> handleV1SyncMysql(eventId, camp, eventType, costMicros, effectiveDate);
                case V2_REDIS_LUA_SINGLE -> handleV2CentralizedLua(eventId, camp, eventType, costMicros, effectiveDate);
                case V3_LEASE_MICROBATCH -> handleV3LeaseAndTailLua(eventId, camp, eventType, costMicros, effectiveDate);
            };
        } catch (BlockException rateLimited) {
            metrics.recordBillingRequest(mode.name(), "RATE_LIMITED");
            return new BillingDecision(false, "RATE_LIMITED", "SENTINEL_FLOW_CONTROL", 0L);
        }
    }

    private BillingDecision handleV1SyncMysql(String eventId, CampaignStatusCache.CampaignSnapshot camp,
                                              String eventType, long costMicros, LocalDate bizDate) {
        BillingMessagePayload cmd = new BillingMessagePayload(
                eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, false);
        AccountLedgerService.SettlementOutcome out = accountLedgerService.settleSyncV1(cmd);
        if (!out.accepted()) {
            statusCache.publishInvalidate(camp.campaignId());
            metrics.recordBillingRequest(BillingMode.V1_MYSQL_LOCK.name(), "REJECTED");
            return new BillingDecision(false, out.code(), "V1_MYSQL_ROW_LOCK", 0L);
        }
        metrics.recordBillingRequest(BillingMode.V1_MYSQL_LOCK.name(), out.code());
        return new BillingDecision(true, out.code(), "V1_MYSQL_ROW_LOCK", out.advertiserChargedMicros());
    }

    private BillingDecision handleV2CentralizedLua(String eventId, CampaignStatusCache.CampaignSnapshot camp,
                                                   String eventType, long costMicros, LocalDate bizDate) {
        LuaDeductResult res = executeRedisQuotaLuaWithCircuitBreaker(eventId, camp, costMicros, 0L, bizDate);
        if (res.fallbackTriggered()) {
            return handleEmergencyFallback(eventId, camp, eventType, costMicros, bizDate, BillingMode.V2_REDIS_LUA_SINGLE);
        }
        if (res.code() == 0) {
            metrics.recordBillingRequest(BillingMode.V2_REDIS_LUA_SINGLE.name(), "DUPLICATE");
            return new BillingDecision(true, "DUPLICATE", "V2_REDIS_LUA", 0L);
        }
        if (res.code() < 0) {
            handleQuotaRejectionPause(camp.campaignId(), res.tag());
            metrics.recordBillingRequest(BillingMode.V2_REDIS_LUA_SINGLE.name(), "REJECTED");
            return new BillingDecision(false, res.tag(), "V2_REDIS_LUA", 0L);
        }
        metrics.recordCentralLuaHit();
        handleExhaustionTag(camp.campaignId(), res.tag());
        publishToKafka(props.getKafka().getBillingSingleTopic(),
                new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true));
        metrics.recordBillingRequest(BillingMode.V2_REDIS_LUA_SINGLE.name(), "ACCEPTED");
        return new BillingDecision(true, "ACCEPTED", "V2_REDIS_LUA", costMicros);
    }

    private BillingDecision handleV3LeaseAndTailLua(String eventId, CampaignStatusCache.CampaignSnapshot camp,
                                                    String eventType, long costMicros, LocalDate bizDate) {
        if (localEventDedup.asMap().putIfAbsent(eventId, Boolean.TRUE) != null) {
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "DUPLICATE");
            return new BillingDecision(true, "DUPLICATE", "V3_LOCAL_DEDUP", 0L);
        }

        long configuredSlice = props.getBilling().getLeaseSliceMicros();
        boolean allowLeasing = costMicros <= (long) (configuredSlice * props.getBilling().getMaxBidToSliceRatio())
                && camp.dailyBudgetMicros() >= configuredSlice * 2;

        String bucketKey = camp.campaignId() + ":" + bizDate;
        LeaseBucket bucket = leaseBuckets.computeIfAbsent(bucketKey,
                k -> new LeaseBucket(camp.advertiserId(), camp.campaignId(), bizDate));

        if (allowLeasing) {
            if (tryConsumeFromLocalLease(bucket, costMicros)) {
                metrics.recordLeaseLocalHit();
                publishToKafka(props.getKafka().getBillingTopic(),
                        new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true));
                metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_LOCAL_LEASE");
                return new BillingDecision(true, "ACCEPTED", "V3_LOCAL_LEASE_CAS", costMicros);
            }
        }

        long desiredSlice = allowLeasing ? configuredSlice : 0L;
        if (allowLeasing) {
            bucket.refillLock.lock();
            try {
                // Double-check after acquiring refill lock: another thread may have just refilled the slice!
                if (tryConsumeFromLocalLease(bucket, costMicros)) {
                    metrics.recordLeaseLocalHit();
                    publishToKafka(props.getKafka().getBillingTopic(),
                            new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true));
                    metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_LOCAL_LEASE");
                    return new BillingDecision(true, "ACCEPTED", "V3_LOCAL_LEASE_CAS", costMicros);
                }
                return acquireSliceOrTailUnderLock(eventId, camp, eventType, costMicros, bizDate, desiredSlice, bucket);
            } finally {
                bucket.refillLock.unlock();
            }
        } else {
            return acquireSliceOrTailUnderLock(eventId, camp, eventType, costMicros, bizDate, 0L, bucket);
        }
    }

    private BillingDecision acquireSliceOrTailUnderLock(String eventId, CampaignStatusCache.CampaignSnapshot camp,
                                                        String eventType, long costMicros, LocalDate bizDate,
                                                        long desiredSlice, LeaseBucket bucket) {
        LuaDeductResult res = executeRedisQuotaLuaWithCircuitBreaker(eventId, camp, costMicros, desiredSlice, bizDate);
        if (res.fallbackTriggered()) {
            return handleEmergencyFallback(eventId, camp, eventType, costMicros, bizDate, BillingMode.V3_LEASE_MICROBATCH);
        }
        if (res.code() == 0) {
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "DUPLICATE");
            return new BillingDecision(true, "DUPLICATE", "V3_REDIS_DEDUP", 0L);
        }
        if (res.code() < 0) {
            localEventDedup.invalidate(eventId);
            // Return any tiny leftover fragment < costMicros before marking exhausted
            drainBucketToRedis(bucket);
            handleQuotaRejectionPause(camp.campaignId(), res.tag());
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "REJECTED");
            return new BillingDecision(false, res.tag(), "V3_TAIL_REJECT", 0L);
        }

        if (res.code() == 1) {
            if (res.extraLeaseMicros() > 0) {
                bucket.remainingMicros.addAndGet(res.extraLeaseMicros());
            }
            metrics.recordLeaseAcquire();
            publishToKafka(props.getKafka().getBillingTopic(),
                    new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true));
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_LEASE_ACQUIRE");
            return new BillingDecision(true, "ACCEPTED", "V3_QUOTA_LEASE_REFILL", costMicros);
        }

        // res.code() == 2 -> Tail <= 15% centralized Lua atomic deduction
        metrics.recordCentralLuaHit();
        handleExhaustionTag(camp.campaignId(), res.tag());
        publishToKafka(props.getKafka().getBillingTopic(),
                new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true));
        metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_TAIL_LUA");
        return new BillingDecision(true, "ACCEPTED", "V3_TAIL_CENTRAL_LUA", costMicros);
    }

    private boolean tryConsumeFromLocalLease(LeaseBucket bucket, long costMicros) {
        while (true) {
            long cur = bucket.remainingMicros.get();
            if (cur < costMicros) {
                return false;
            }
            if (bucket.remainingMicros.compareAndSet(cur, cur - costMicros)) {
                return true;
            }
        }
    }

    private record LuaDeductResult(long code, long extraLeaseMicros, String tag, boolean fallbackTriggered) {}

    @SuppressWarnings("unchecked")
    private LuaDeductResult executeRedisQuotaLuaWithCircuitBreaker(
            String eventId, CampaignStatusCache.CampaignSnapshot camp,
            long costMicros, long sliceMicros, LocalDate bizDate) {
        Entry redisEntry = null;
        try {
            redisEntry = SphU.entry(InfraConfig.SENTINEL_REDIS_QUOTA_RESOURCE);
            if (simulateRedisOutage) {
                throw new RuntimeException("Simulated Redis timeout/connection failure");
            }
            long tailThreshold = (long) (camp.dailyBudgetMicros() * props.getBilling().getTailBudgetRatio());
            List<Object> raw = redisTemplate.execute(
                    acquireLeaseOrDeductScript,
                    List.of(
                            RedisKeyHelper.balKey(camp.advertiserId()),
                            RedisKeyHelper.advSpentKey(bizDate, camp.advertiserId()),
                            RedisKeyHelper.advCapKey(camp.advertiserId()),
                            RedisKeyHelper.campSpentKey(bizDate, camp.campaignId()),
                            RedisKeyHelper.campCapKey(camp.campaignId()),
                            RedisKeyHelper.campStatusKey(camp.campaignId()),
                            RedisKeyHelper.dedupKey(bizDate, eventId)
                    ),
                    String.valueOf(costMicros),
                    String.valueOf(sliceMicros),
                    String.valueOf(tailThreshold),
                    String.valueOf(DEDUP_TTL_SECONDS)
            );
            if (raw == null || raw.size() < 3) {
                throw new IllegalStateException("Unexpected empty Lua response");
            }
            long code = ((Number) raw.get(0)).longValue();
            long extra = ((Number) raw.get(1)).longValue();
            String tag = String.valueOf(raw.get(2));
            return new LuaDeductResult(code, extra, tag, false);
        } catch (BlockException degraded) {
            return new LuaDeductResult(0, 0, "SENTINEL_DEGRADED", true);
        } catch (Throwable ex) {
            Tracer.trace(ex);
            log.warn("Redis quota Lua failed, entering Sentinel emergency fallback: {}", ex.getMessage());
            return new LuaDeductResult(0, 0, "REDIS_ERROR_FALLBACK", true);
        } finally {
            if (redisEntry != null) {
                redisEntry.exit();
            }
        }
    }

    private BillingDecision handleEmergencyFallback(String eventId, CampaignStatusCache.CampaignSnapshot camp,
                                                    String eventType, long costMicros, LocalDate bizDate,
                                                    BillingMode mode) {
        long cap = props.getBilling().getEmergencyFallbackCapMicros();
        AtomicLong used = emergencyFallbackUsed.computeIfAbsent(camp.campaignId(), id -> new AtomicLong(0L));
        while (true) {
            long cur = used.get();
            if (cur + costMicros > cap) {
                localEventDedup.invalidate(eventId);
                metrics.recordBillingRequest(mode.name(), "FALLBACK_CAP_EXCEEDED");
                return new BillingDecision(false, "REDIS_DEGRADED_CAP_EXCEEDED", "SENTINEL_CIRCUIT_BREAKER", 0L);
            }
            if (used.compareAndSet(cur, cur + costMicros)) {
                metrics.recordEmergencyFallback();
                publishToKafka(props.getKafka().getBillingTopic(),
                        new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, false));
                metrics.recordBillingRequest(mode.name(), "ACCEPTED_EMERGENCY_FALLBACK");
                return new BillingDecision(true, "ACCEPTED_DEGRADED", "SENTINEL_EMERGENCY_QUOTA", costMicros);
            }
        }
    }

    private void handleQuotaRejectionPause(long campaignId, String tag) {
        if (CampaignStatus.PAUSED_DAILY_BUDGET.name().equals(tag)) {
            campaignBudgetService.updateCampaignStatus(campaignId, CampaignStatus.PAUSED_DAILY_BUDGET);
        } else if (CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name().equals(tag)) {
            campaignBudgetService.updateCampaignStatus(campaignId, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE);
        } else {
            statusCache.evictLocal(campaignId);
        }
    }

    private void handleExhaustionTag(long campaignId, String tag) {
        if ("EXHAUSTED_DAILY_BUDGET".equals(tag)) {
            recallCampaignLease(campaignId);
            campaignBudgetService.updateCampaignStatus(campaignId, CampaignStatus.PAUSED_DAILY_BUDGET);
        } else if ("EXHAUSTED_BALANCE".equals(tag)) {
            recallCampaignLease(campaignId);
            campaignBudgetService.updateCampaignStatus(campaignId, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE);
        }
    }

    private void publishToKafka(String topic, BillingMessagePayload payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            kafkaTemplate.send(topic, String.valueOf(payload.advertiserId()), json);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize billing payload", e);
        }
    }

    public long recallCampaignLease(long campaignId) {
        long returned = 0L;
        for (Map.Entry<String, LeaseBucket> entry : leaseBuckets.entrySet()) {
            LeaseBucket b = entry.getValue();
            if (b.campaignId == campaignId) {
                returned += drainBucketToRedis(b);
            }
        }
        return returned;
    }

    @PreDestroy
    public long recallAllLeases() {
        long totalReturned = 0L;
        for (LeaseBucket bucket : leaseBuckets.values()) {
            totalReturned += drainBucketToRedis(bucket);
        }
        return totalReturned;
    }

    private long drainBucketToRedis(LeaseBucket bucket) {
        long unused = bucket.remainingMicros.getAndSet(0L);
        if (unused <= 0) {
            return 0L;
        }
        try {
            redisTemplate.execute(
                    releaseLeaseScript,
                    List.of(
                            RedisKeyHelper.balKey(bucket.advertiserId),
                            RedisKeyHelper.advSpentKey(bucket.bizDate, bucket.advertiserId),
                            RedisKeyHelper.campSpentKey(bucket.bizDate, bucket.campaignId)
                    ),
                    String.valueOf(unused)
            );
        } catch (Exception e) {
            log.warn("Failed to release unused lease {} for campaign {}: {}", unused, bucket.campaignId, e.getMessage());
        }
        return unused;
    }

    public void resetLocalBenchmarkState() {
        leaseBuckets.clear();
        emergencyFallbackUsed.clear();
        localEventDedup.invalidateAll();
    }
}
