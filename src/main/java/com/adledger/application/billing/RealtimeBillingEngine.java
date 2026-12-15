package com.adledger.application.billing;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.application.sharding.GeneticSnowflakeIdGenerator;
import com.adledger.domain.BillingMode;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.config.InfraConfig;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import com.adledger.infrastructure.web.TraceIdFilter;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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
        final AtomicLong unreportedConsumedMicros = new AtomicLong(0L);
        volatile long currentEpoch = 0L;
        volatile boolean hasRedisHolding = false;
        final ReentrantLock refillLock = new ReentrantLock();

        LeaseBucket(long advertiserId, long campaignId, LocalDate bizDate) {
            this.advertiserId = advertiserId;
            this.campaignId = campaignId;
            this.bizDate = bizDate;
        }

        String zsetMember(String nodeId) {
            return advertiserId + ":" + campaignId + ":" + nodeId;
        }
    }

    private final String nodeId;

    private final AdLedgerProperties props;
    private final CampaignStatusCache statusCache;
    private final CampaignBudgetService campaignBudgetService;
    private final AccountLedgerService accountLedgerService;
    private final OutboxAndReconMapper outboxMapper;
    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> acquireLeaseOrDeductScript;
    private final DefaultRedisScript<Long> releaseLeaseScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> leaseHeartbeatScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> reapExpiredLeaseScript;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AdLedgerMetrics metrics;

    private final ConcurrentHashMap<String, LeaseBucket> leaseBuckets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicLong> emergencyFallbackUsed = new ConcurrentHashMap<>();
    private final AtomicLong deductSeq = new AtomicLong(0L);
    private final Cache<String, Boolean> localEventDedup = Caffeine.newBuilder()
            .maximumSize(200_000)
            .expireAfterWrite(Duration.ofMinutes(15))
            .build();

    private volatile boolean simulateRedisOutage = false;
    private volatile boolean simulateKafkaOutage = false;

    public RealtimeBillingEngine(AdLedgerProperties props,
                                 CampaignStatusCache statusCache,
                                 CampaignBudgetService campaignBudgetService,
                                 AccountLedgerService accountLedgerService,
                                 OutboxAndReconMapper outboxMapper,
                                 StringRedisTemplate redisTemplate,
                                 @SuppressWarnings("rawtypes") DefaultRedisScript<List> acquireLeaseOrDeductScript,
                                 DefaultRedisScript<Long> releaseLeaseScript,
                                 @SuppressWarnings("rawtypes") DefaultRedisScript<List> leaseHeartbeatScript,
                                 @SuppressWarnings("rawtypes") DefaultRedisScript<List> reapExpiredLeaseScript,
                                 KafkaTemplate<String, String> kafkaTemplate,
                                 AdLedgerMetrics metrics) {
        this.props = props;
        String configuredNode = props.getCluster().getNodeId();
        this.nodeId = (configuredNode != null && !configuredNode.isBlank())
                ? configuredNode.trim()
                : ("node-" + UUID.randomUUID().toString().substring(0, 8));
        this.statusCache = statusCache;
        this.campaignBudgetService = campaignBudgetService;
        this.accountLedgerService = accountLedgerService;
        this.outboxMapper = outboxMapper;
        this.redisTemplate = redisTemplate;
        this.acquireLeaseOrDeductScript = acquireLeaseOrDeductScript;
        this.releaseLeaseScript = releaseLeaseScript;
        this.leaseHeartbeatScript = leaseHeartbeatScript;
        this.reapExpiredLeaseScript = reapExpiredLeaseScript;
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
    }

    @PostConstruct
    public void registerClusterLeaseRecallHooks() {
        statusCache.registerLeaseRecallHooks(this::recallCampaignLease, this::recallAllLeases);
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setSimulateRedisOutage(boolean simulateRedisOutage) {
        this.simulateRedisOutage = simulateRedisOutage;
    }

    public void setSimulateKafkaOutage(boolean simulateKafkaOutage) {
        this.simulateKafkaOutage = simulateKafkaOutage;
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
                eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, false, nodeId, 0L, MDC.get(TraceIdFilter.MDC_TRACE_KEY));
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
        LuaDeductResult res = executeRedisQuotaLuaWithCircuitBreaker(
                eventId, camp, costMicros, 0L, 0L, bizDate, nodeId, props.getBilling().getLeaseTtlMs());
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
        publishBillingPayloadReliably(props.getKafka().getBillingSingleTopic(),
                new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true, nodeId, 0L, MDC.get(TraceIdFilter.MDC_TRACE_KEY), nextDeductToken("CENTRAL")));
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

        if (allowLeasing && tryConsumeFromLocalLease(bucket, costMicros)) {
            long epochSnap = bucket.currentEpoch;
            metrics.recordLeaseLocalHit();
            publishBillingPayloadReliably(props.getKafka().getBillingTopic(),
                    new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true, nodeId, epochSnap, MDC.get(TraceIdFilter.MDC_TRACE_KEY), nextDeductToken("LEASE")));
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_LOCAL_LEASE");
            return new BillingDecision(true, "ACCEPTED", "V3_LOCAL_LEASE_CAS", costMicros);
        }

        long desiredSlice = allowLeasing ? configuredSlice : 0L;
        if (allowLeasing) {
            bucket.refillLock.lock();
            try {
                if (tryConsumeFromLocalLease(bucket, costMicros)) {
                    long epochSnap = bucket.currentEpoch;
                    metrics.recordLeaseLocalHit();
                    publishBillingPayloadReliably(props.getKafka().getBillingTopic(),
                            new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true, nodeId, epochSnap, MDC.get(TraceIdFilter.MDC_TRACE_KEY), nextDeductToken("LEASE")));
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
        long curLocalRem = Math.max(0L, bucket.remainingMicros.get());
        LuaDeductResult res = executeRedisQuotaLuaWithCircuitBreaker(
                eventId, camp, costMicros, desiredSlice, curLocalRem, bizDate, nodeId, props.getBilling().getLeaseTtlMs());
        if (res.fallbackTriggered()) {
            return handleEmergencyFallback(eventId, camp, eventType, costMicros, bizDate, BillingMode.V3_LEASE_MICROBATCH);
        }
        if (res.code() == 0) {
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "DUPLICATE");
            return new BillingDecision(true, "DUPLICATE", "V3_REDIS_DEDUP", 0L);
        }
        if (res.code() < 0) {
            localEventDedup.invalidate(eventId);
            drainBucketToRedis(bucket);
            handleQuotaRejectionPause(camp.campaignId(), res.tag());
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "REJECTED");
            return new BillingDecision(false, res.tag(), "V3_TAIL_REJECT", 0L);
        }

        if (res.code() == 1) {
            bucket.unreportedConsumedMicros.set(0L);
            bucket.currentEpoch = res.leaseEpoch();
            bucket.hasRedisHolding = true;
            if (res.extraLeaseMicros() > 0) {
                bucket.remainingMicros.addAndGet(res.extraLeaseMicros());
            }
            metrics.recordLeaseAcquire();
            publishBillingPayloadReliably(props.getKafka().getBillingTopic(),
                    new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true, nodeId, res.leaseEpoch(), MDC.get(TraceIdFilter.MDC_TRACE_KEY), nextDeductToken("REFILL")));
            metrics.recordBillingRequest(BillingMode.V3_LEASE_MICROBATCH.name(), "ACCEPTED_LEASE_ACQUIRE");
            return new BillingDecision(true, "ACCEPTED", "V3_QUOTA_LEASE_REFILL", costMicros);
        }

        metrics.recordCentralLuaHit();
        handleExhaustionTag(camp.campaignId(), res.tag());
        publishBillingPayloadReliably(props.getKafka().getBillingTopic(),
                new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, true, nodeId, 0L, MDC.get(TraceIdFilter.MDC_TRACE_KEY), nextDeductToken("CENTRAL")));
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
                bucket.unreportedConsumedMicros.addAndGet(costMicros);
                return true;
            }
        }
    }

    public record LuaDeductResult(long code, long extraLeaseMicros, String tag, long leaseEpoch, boolean fallbackTriggered) {}

    public LuaDeductResult acquireRawLeaseAsNode(String customNodeId, String eventId,
                                                 CampaignStatusCache.CampaignSnapshot camp,
                                                 long costMicros, long sliceMicros,
                                                 long ttlMs, LocalDate bizDate) {
        return acquireRawLeaseAsNode(customNodeId, eventId, camp, costMicros, sliceMicros, 0L, ttlMs, bizDate);
    }

    @SuppressWarnings("unchecked")
    public LuaDeductResult acquireRawLeaseAsNode(String customNodeId, String eventId,
                                                 CampaignStatusCache.CampaignSnapshot camp,
                                                 long costMicros, long sliceMicros,
                                                 long curLocalRemMicros,
                                                 long ttlMs, LocalDate bizDate) {
        long advId = camp.advertiserId();
        long campId = camp.campaignId();
        long tailThreshold = (long) (camp.dailyBudgetMicros() * props.getBilling().getTailBudgetRatio());
        long expireAtMs = System.currentTimeMillis() + ttlMs;
        String wakeupMember = advId + ":" + campId + ":" + customNodeId;

        if (sliceMicros > costMicros) {
            // Write-ahead single-key wakeup hint BEFORE single-slot Lua: eliminates crash gap between Lua and wakeup registration!
            redisTemplate.opsForZSet().add(RedisKeyHelper.globalLeaseWakeupKey(bizDate), wakeupMember, expireAtMs);
        }

        List<Object> raw = redisTemplate.execute(
                acquireLeaseOrDeductScript,
                List.of(
                        RedisKeyHelper.balKey(advId),
                        RedisKeyHelper.advSpentKey(bizDate, advId),
                        RedisKeyHelper.advCapKey(advId),
                        RedisKeyHelper.campSpentKey(bizDate, advId, campId),
                        RedisKeyHelper.campCapKey(advId, campId),
                        RedisKeyHelper.campStatusKey(advId, campId),
                        RedisKeyHelper.dedupKey(bizDate, advId, eventId),
                        RedisKeyHelper.leaseHoldKey(bizDate, advId, campId),
                        RedisKeyHelper.leaseExpKey(bizDate, advId),
                        RedisKeyHelper.leaseEpochKey(bizDate, advId, campId)
                ),
                String.valueOf(costMicros),
                String.valueOf(sliceMicros),
                String.valueOf(tailThreshold),
                String.valueOf(DEDUP_TTL_SECONDS),
                customNodeId,
                String.valueOf(expireAtMs),
                String.valueOf(curLocalRemMicros),
                String.valueOf(advId),
                String.valueOf(campId)
        );
        if (raw == null || raw.size() < 4) {
            throw new IllegalStateException("Unexpected empty Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        long extra = ((Number) raw.get(1)).longValue();
        String tag = String.valueOf(raw.get(2));
        long epoch = ((Number) raw.get(3)).longValue();
        if (sliceMicros > costMicros && code != 1L && curLocalRemMicros <= 0) {
            redisTemplate.opsForZSet().remove(RedisKeyHelper.globalLeaseWakeupKey(bizDate), wakeupMember);
        }
        return new LuaDeductResult(code, extra, tag, epoch, false);
    }

    private LuaDeductResult executeRedisQuotaLuaWithCircuitBreaker(
            String eventId, CampaignStatusCache.CampaignSnapshot camp,
            long costMicros, long sliceMicros, long curLocalRemMicros,
            LocalDate bizDate, String targetNodeId, long ttlMs) {
        Entry redisEntry = null;
        try {
            redisEntry = SphU.entry(InfraConfig.SENTINEL_REDIS_QUOTA_RESOURCE);
            if (simulateRedisOutage) {
                throw new RuntimeException("Simulated Redis timeout/connection failure");
            }
            return acquireRawLeaseAsNode(targetNodeId, eventId, camp, costMicros, sliceMicros, curLocalRemMicros, ttlMs, bizDate);
        } catch (BlockException degraded) {
            return new LuaDeductResult(0, 0, "SENTINEL_DEGRADED", 0L, true);
        } catch (Throwable ex) {
            Tracer.trace(ex);
            log.warn("Redis quota Lua failed, entering Sentinel emergency fallback: {}", ex.getMessage());
            return new LuaDeductResult(0, 0, "REDIS_ERROR_FALLBACK", 0L, true);
        } finally {
            if (redisEntry != null) {
                redisEntry.exit();
            }
        }
    }

    @Scheduled(fixedDelay = 2000L)
    @SuppressWarnings("unchecked")
    public void heartbeatActiveLeases() {
        long newExpireAt = System.currentTimeMillis() + props.getBilling().getLeaseTtlMs();
        for (LeaseBucket bucket : leaseBuckets.values()) {
            if (!bucket.refillLock.tryLock()) {
                continue;
            }
            try {
                long rem = bucket.remainingMicros.get();
                bucket.unreportedConsumedMicros.set(0L);
                if (rem <= 0 && !bucket.hasRedisHolding) {
                    continue;
                }
                long sentEpoch = bucket.currentEpoch;
                String member = bucket.zsetMember(nodeId);
                try {
                    // Keep extending TTL as long as EITHER local `rem > 0` OR in-flight clicks are still queued in Kafka
                    // (`hasRedisHolding`), preventing false self-reaping when Kafka consumer backlog exceeds leaseTtlMs!
                    List<Object> res = redisTemplate.execute(
                            leaseHeartbeatScript,
                            List.of(
                                    RedisKeyHelper.leaseHoldKey(bucket.bizDate, bucket.advertiserId, bucket.campaignId),
                                    RedisKeyHelper.leaseExpKey(bucket.bizDate, bucket.advertiserId),
                                    RedisKeyHelper.leaseFencedKey(bucket.bizDate, bucket.advertiserId, bucket.campaignId, nodeId)
                            ),
                            nodeId,
                            String.valueOf(sentEpoch),
                            String.valueOf(newExpireAt),
                            member
                    );
                    if (res != null && !res.isEmpty()) {
                        long code = ((Number) res.get(0)).longValue();
                        String tag = res.size() >= 3 ? String.valueOf(res.get(2)) : "";
                        if (code < 0 && bucket.currentEpoch == sentEpoch) {
                            bucket.hasRedisHolding = false;
                            long dropped = bucket.remainingMicros.getAndSet(0L);
                            log.warn("Self-fenced stale local lease ({} micros) on campaign {} due to {}",
                                    dropped, bucket.campaignId, tag);
                        } else if ("DRAINED_CLEAN".equals(tag)) {
                            bucket.hasRedisHolding = false;
                            redisTemplate.opsForZSet().remove(RedisKeyHelper.globalLeaseWakeupKey(bucket.bizDate), member);
                        } else if (code == 1L) {
                            redisTemplate.opsForZSet().add(RedisKeyHelper.globalLeaseWakeupKey(bucket.bizDate), member, newExpireAt);
                        }
                    }
                } catch (Exception e) {
                    log.warn("Lease heartbeat failed for campaign {}: {}", bucket.campaignId, e.getMessage());
                }
            } finally {
                bucket.refillLock.unlock();
            }
        }
    }

    @Scheduled(fixedDelay = 2000L)
    public long reapExpiredDeadNodeLeases() {
        return reapExpiredDeadNodeLeasesForDate(LocalDate.now());
    }

    @SuppressWarnings("unchecked")
    public long reapExpiredDeadNodeLeasesForDate(LocalDate bizDate) {
        long nowMs = System.currentTimeMillis();
        String wakeupKey = RedisKeyHelper.globalLeaseWakeupKey(bizDate);
        Set<String> expiredMembers;
        try {
            expiredMembers = redisTemplate.opsForZSet().rangeByScore(wakeupKey, 0, nowMs);
        } catch (Exception e) {
            return 0L;
        }
        if (expiredMembers == null || expiredMembers.isEmpty()) {
            return 0L;
        }
        long totalReaped = 0L;
        for (String member : expiredMembers) {
            String[] parts = member.split(":", 3);
            if (parts.length < 3) {
                redisTemplate.opsForZSet().remove(wakeupKey, member);
                continue;
            }
            long advId = Long.parseLong(parts[0]);
            long campId = Long.parseLong(parts[1]);
            String deadNodeId = parts[2];
            try {
                List<Object> res = redisTemplate.execute(
                        reapExpiredLeaseScript,
                        List.of(
                                RedisKeyHelper.leaseExpKey(bizDate, advId),
                                RedisKeyHelper.leaseHoldKey(bizDate, advId, campId),
                                RedisKeyHelper.leaseFencedKey(bizDate, advId, campId, deadNodeId),
                                RedisKeyHelper.balKey(advId),
                                RedisKeyHelper.advSpentKey(bizDate, advId),
                                RedisKeyHelper.campSpentKey(bizDate, advId, campId),
                                RedisKeyHelper.campCapKey(advId, campId),
                                RedisKeyHelper.campStatusKey(advId, campId)
                        ),
                        member,
                        deadNodeId,
                        String.valueOf(nowMs)
                );
                if (res != null && res.size() >= 3) {
                    long code = ((Number) res.get(0)).longValue();
                    String tag = String.valueOf(res.get(2));
                    if (code == 1L) {
                        redisTemplate.opsForZSet().remove(wakeupKey, member);
                        long reaped = ((Number) res.get(1)).longValue();
                        totalReaped += reaped;
                        metrics.recordDeadLeaseReaped(reaped);
                        if ("REAPED_AND_RESUMED".equals(tag)) {
                            campaignBudgetService.transitionCampaignStatusCas(
                                    campId, CampaignStatus.PAUSED_DAILY_BUDGET, CampaignStatus.ACTIVE);
                        } else {
                            statusCache.publishInvalidate(campId);
                        }
                        log.info("Reaped {} micros of expired quota lease from dead node {} on campaign {} ({})",
                                reaped, deadNodeId, campId, tag);
                    } else if ("NO_HOLDING".equals(tag)) {
                        redisTemplate.opsForZSet().remove(wakeupKey, member);
                    } else if ("NOT_EXPIRED".equals(tag)) {
                        Double actualScore = redisTemplate.opsForZSet().score(RedisKeyHelper.leaseExpKey(bizDate, advId), member);
                        if (actualScore == null) {
                            redisTemplate.opsForZSet().remove(wakeupKey, member);
                        } else {
                            redisTemplate.opsForZSet().add(wakeupKey, member, actualScore);
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("Failed to reap expired lease member {}: {}", member, e.getMessage());
            }
        }
        return totalReaped;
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
                publishBillingPayloadReliably(props.getKafka().getBillingTopic(),
                        new BillingMessagePayload(eventId, camp.advertiserId(), camp.campaignId(), bizDate, eventType, costMicros, false, nodeId, 0L, MDC.get(TraceIdFilter.MDC_TRACE_KEY)));
                metrics.recordBillingRequest(mode.name(), "ACCEPTED_EMERGENCY_FALLBACK");
                return new BillingDecision(true, "ACCEPTED_DEGRADED", "SENTINEL_EMERGENCY_QUOTA", costMicros);
            }
        }
    }

    private void handleQuotaRejectionPause(long campaignId, String tag) {
        if (CampaignStatus.PAUSED_DAILY_BUDGET.name().equals(tag)) {
            campaignBudgetService.transitionCampaignStatusCas(
                    campaignId, CampaignStatus.ACTIVE, CampaignStatus.PAUSED_DAILY_BUDGET);
        } else if (CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name().equals(tag)) {
            campaignBudgetService.transitionCampaignStatusCas(
                    campaignId, CampaignStatus.ACTIVE, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE);
        } else {
            statusCache.evictLocal(campaignId);
        }
    }

    private void handleExhaustionTag(long campaignId, String tag) {
        if ("EXHAUSTED_DAILY_BUDGET".equals(tag)) {
            recallCampaignLease(campaignId);
            campaignBudgetService.transitionCampaignStatusCas(
                    campaignId, CampaignStatus.ACTIVE, CampaignStatus.PAUSED_DAILY_BUDGET);
        } else if ("EXHAUSTED_BALANCE".equals(tag)) {
            recallCampaignLease(campaignId);
            campaignBudgetService.transitionCampaignStatusCas(
                    campaignId, CampaignStatus.ACTIVE, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE);
        }
    }

    public void publishBillingPayloadReliably(String topic, BillingMessagePayload p) {
        String json = serializeFastJson(p);
        if (simulateKafkaOutage) {
            persistFallbackOutbox(topic, p, json);
            return;
        }
        try {
            int partition = GeneticSnowflakeIdGenerator.coShardedKafkaPartition(
                    p.advertiserId(), props.getKafka().getPartitions());
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    topic, partition, String.valueOf(p.advertiserId()), json);
            if (p.traceId() != null && !p.traceId().isBlank()) {
                record.headers().add(TraceIdFilter.TRACE_HEADER, p.traceId().getBytes(StandardCharsets.UTF_8));
            }
            kafkaTemplate.send(record).whenComplete((res, ex) -> {
                if (ex != null) {
                    log.warn("Async Kafka send failed for event {}, falling back to local MySQL Outbox: {}",
                            p.eventId(), ex.getMessage());
                    persistFallbackOutbox(topic, p, json);
                }
            });
        } catch (Exception syncEx) {
            log.warn("Sync Kafka send failed for event {}, falling back to local MySQL Outbox: {}",
                    p.eventId(), syncEx.getMessage());
            persistFallbackOutbox(topic, p, json);
        }
    }

    public void persistFallbackOutbox(String topic, BillingMessagePayload p, String json) {
        try {
            OutboxEvent outbox = new OutboxEvent();
            outbox.setEventKey("BILLING_FALLBACK:" + p.eventId());
            outbox.setTopic(topic);
            outbox.setShardingKey(String.valueOf(p.advertiserId()));
            outbox.setPayload(json);
            outbox.setStatus("PENDING");
            outbox.setRetryCount(0);
            outboxMapper.insertOutbox(outbox);
            metrics.recordKafkaOutboxFallback();
        } catch (DuplicateKeyException ignored) {
        }
    }

    private static String serializeFastJson(BillingMessagePayload p) {
        StringBuilder sb = new StringBuilder(192);
        sb.append("{\"eventId\":\"").append(p.eventId())
          .append("\",\"advertiserId\":").append(p.advertiserId())
          .append(",\"campaignId\":").append(p.campaignId())
          .append(",\"bizDate\":\"").append(p.bizDate())
          .append("\",\"eventType\":\"").append(p.eventType())
          .append("\",\"rawCostMicros\":").append(p.rawCostMicros())
          .append(",\"redisPreDeducted\":").append(p.redisPreDeducted());
        if (p.nodeId() != null) {
            sb.append(",\"nodeId\":\"").append(p.nodeId()).append('"');
        }
        sb.append(",\"leaseEpoch\":").append(p.leaseEpoch());
        if (p.traceId() != null) {
            sb.append(",\"traceId\":\"").append(p.traceId()).append('"');
        }
        if (p.deductToken() != null) {
            sb.append(",\"deductToken\":\"").append(p.deductToken()).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    private String nextDeductToken(String kind) {
        return kind + ":" + nodeId + "#" + deductSeq.incrementAndGet();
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
        bucket.refillLock.lock();
        try {
            long unused = bucket.remainingMicros.getAndSet(0L);
            long consumed = bucket.unreportedConsumedMicros.getAndSet(0L);
            if (unused <= 0 && consumed <= 0 && bucket.currentEpoch == 0L) {
                return 0L;
            }
            String member = bucket.zsetMember(nodeId);
            long drainGraceExpireAt = System.currentTimeMillis() + 30_000L;
            try {
                redisTemplate.execute(
                        releaseLeaseScript,
                        List.of(
                                RedisKeyHelper.balKey(bucket.advertiserId),
                                RedisKeyHelper.advSpentKey(bucket.bizDate, bucket.advertiserId),
                                RedisKeyHelper.campSpentKey(bucket.bizDate, bucket.advertiserId, bucket.campaignId),
                                RedisKeyHelper.leaseHoldKey(bucket.bizDate, bucket.advertiserId, bucket.campaignId),
                                RedisKeyHelper.leaseExpKey(bucket.bizDate, bucket.advertiserId)
                        ),
                        String.valueOf(unused),
                        nodeId,
                        member,
                        String.valueOf(drainGraceExpireAt)
                );
                Double stillInFlightScore = redisTemplate.opsForZSet().score(
                        RedisKeyHelper.leaseExpKey(bucket.bizDate, bucket.advertiserId), member);
                if (stillInFlightScore == null) {
                    bucket.hasRedisHolding = false;
                    redisTemplate.opsForZSet().remove(RedisKeyHelper.globalLeaseWakeupKey(bucket.bizDate), member);
                } else {
                    redisTemplate.opsForZSet().add(RedisKeyHelper.globalLeaseWakeupKey(bucket.bizDate), member, stillInFlightScore);
                }
            } catch (Exception e) {
                if (unused > 0) {
                    log.warn("Failed to release unused lease {} for campaign {}: {}", unused, bucket.campaignId, e.getMessage());
                }
            }
            return unused;
        } finally {
            bucket.refillLock.unlock();
        }
    }

    public void resetLocalBenchmarkState() {
        recallAllLeases();
        leaseBuckets.clear();
        emergencyFallbackUsed.clear();
        localEventDedup.invalidateAll();
    }
}
