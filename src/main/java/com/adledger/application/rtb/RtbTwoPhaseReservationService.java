package com.adledger.application.rtb;

import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.billing.RealtimeBillingEngine;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import com.adledger.infrastructure.web.TraceIdFilter;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * RTB Two-Phase Quota Reservation Engine (TCC Try-Confirm-Cancel) with Dual-Tier Crash-Safe Expiration:
 * - L1 Fast Path: In-process Netty HashedWheelTimer (O(1) sub-50ms auto-expiration on healthy node)
 * - L2 Crash-Safe Durable Index: Redis `{adv:<advId>}` durable expiration ZSET + Write-Ahead Wakeup Index
 *   swept by any surviving cluster node if the reserving JVM dies via `kill -9` or OOM!
 */
@Service
public class RtbTwoPhaseReservationService {

    private static final Logger log = LoggerFactory.getLogger(RtbTwoPhaseReservationService.class);
    private static final long RECORD_TTL_SECONDS = 86_400L;

    public record ReserveResult(boolean reserved, String state, long frozenMicros) {}
    public record CommitResult(boolean committed, String state, long settledMicros, long refundedSurplusMicros) {}
    public record CancelResult(boolean released, String state, long releasedMicros) {}

    private final AdLedgerProperties props;
    private final CampaignStatusCache statusCache;
    private final RealtimeBillingEngine billingEngine;
    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> rtbReserveScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> rtbCommitScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> rtbCancelScript;
    private final AdLedgerMetrics metrics;

    private final HashedWheelTimer timingWheel;
    private final ConcurrentHashMap<String, Timeout> pendingTimeouts = new ConcurrentHashMap<>();

    public RtbTwoPhaseReservationService(AdLedgerProperties props,
                                         CampaignStatusCache statusCache,
                                         RealtimeBillingEngine billingEngine,
                                         StringRedisTemplate redisTemplate,
                                         @SuppressWarnings("rawtypes") DefaultRedisScript<List> rtbReserveScript,
                                         @SuppressWarnings("rawtypes") DefaultRedisScript<List> rtbCommitScript,
                                         @SuppressWarnings("rawtypes") DefaultRedisScript<List> rtbCancelScript,
                                         AdLedgerMetrics metrics) {
        this.props = props;
        this.statusCache = statusCache;
        this.billingEngine = billingEngine;
        this.redisTemplate = redisTemplate;
        this.rtbReserveScript = rtbReserveScript;
        this.rtbCommitScript = rtbCommitScript;
        this.rtbCancelScript = rtbCancelScript;
        this.metrics = metrics;
        this.timingWheel = new HashedWheelTimer(
                r -> {
                    Thread t = new Thread(r, "rtb-hashed-wheel-timer");
                    t.setDaemon(true);
                    return t;
                },
                50L, TimeUnit.MILLISECONDS, 512
        );
        this.timingWheel.start();
    }

    @PreDestroy
    public void shutdownWheel() {
        timingWheel.stop();
    }

    public ReserveResult reserve(String reservationId, long campaignId, long maxBidMicros,
                                 Long customTtlMs, LocalDate bizDate) {
        return reserveInternal(reservationId, campaignId, maxBidMicros, customTtlMs, bizDate, true);
    }

    /**
     * Allows chaos tests to simulate an orphaned reservation whose reserving JVM crashed (kill -9) before local HashedWheelTimer fired!
     */
    @SuppressWarnings("unchecked")
    public ReserveResult reserveWithoutLocalWheelForCrashTest(String reservationId, long campaignId,
                                                              long maxBidMicros, long ttlMs, LocalDate bizDate) {
        return reserveInternal(reservationId, campaignId, maxBidMicros, ttlMs, bizDate, false);
    }

    @SuppressWarnings("unchecked")
    private ReserveResult reserveInternal(String reservationId, long campaignId, long maxBidMicros,
                                          Long customTtlMs, LocalDate bizDate, boolean armLocalWheel) {
        LocalDate effectiveDate = (bizDate != null) ? bizDate : LocalDate.now();
        CampaignStatusCache.CampaignSnapshot camp = statusCache.getCampaign(campaignId);
        if (camp == null) {
            return new ReserveResult(false, "CAMPAIGN_NOT_FOUND", 0L);
        }
        long advId = camp.advertiserId();
        long ttlMs = (customTtlMs != null && customTtlMs > 0)
                ? customTtlMs : props.getBilling().getRtbReservationTtlMs();
        long expireAtMs = System.currentTimeMillis() + ttlMs;
        String expMember = advId + ":" + campaignId + ":" + reservationId;

        // Write-ahead single-key wakeup registration BEFORE single-slot Lua ensures zero crash gap!
        redisTemplate.opsForZSet().add(RedisKeyHelper.globalRtbWakeupKey(effectiveDate), expMember, expireAtMs);

        List<Object> raw = redisTemplate.execute(
                rtbReserveScript,
                List.of(
                        RedisKeyHelper.balKey(advId),
                        RedisKeyHelper.advSpentKey(effectiveDate, advId),
                        RedisKeyHelper.advCapKey(advId),
                        RedisKeyHelper.campSpentKey(effectiveDate, advId, campaignId),
                        RedisKeyHelper.campCapKey(advId, campaignId),
                        RedisKeyHelper.campStatusKey(advId, campaignId),
                        RedisKeyHelper.rtbResvKey(advId, reservationId),
                        RedisKeyHelper.rtbExpKey(effectiveDate, advId)
                ),
                String.valueOf(maxBidMicros),
                String.valueOf(advId),
                String.valueOf(campaignId),
                effectiveDate.toString(),
                String.valueOf(RECORD_TTL_SECONDS),
                String.valueOf(expireAtMs),
                expMember
        );
        if (raw == null || raw.size() < 2) {
            throw new IllegalStateException("Empty RTB reserve Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        String state = String.valueOf(raw.get(1));
        if (code == 1L) {
            if (armLocalWheel) {
                Timeout handle = timingWheel.newTimeout(t -> {
                    pendingTimeouts.remove(reservationId);
                    cancelOrExpire(reservationId, advId, campaignId, effectiveDate, true);
                }, ttlMs, TimeUnit.MILLISECONDS);
                pendingTimeouts.put(reservationId, handle);
            }
            return new ReserveResult(true, state, maxBidMicros);
        }
        if (code < 0) {
            redisTemplate.opsForZSet().remove(RedisKeyHelper.globalRtbWakeupKey(effectiveDate), expMember);
        }
        return new ReserveResult(code == 0L, state, 0L);
    }

    @SuppressWarnings("unchecked")
    public CommitResult commit(String reservationId, long campaignId, long clearingPriceMicros,
                               String eventType, LocalDate bizDate) {
        LocalDate effectiveDate = (bizDate != null) ? bizDate : LocalDate.now();
        CampaignStatusCache.CampaignSnapshot camp = statusCache.getCampaign(campaignId);
        if (camp == null) {
            return new CommitResult(false, "CAMPAIGN_NOT_FOUND", 0L, 0L);
        }
        long advId = camp.advertiserId();
        String expMember = advId + ":" + campaignId + ":" + reservationId;

        Timeout timer = pendingTimeouts.remove(reservationId);
        if (timer != null) {
            timer.cancel();
        }

        List<Object> raw = redisTemplate.execute(
                rtbCommitScript,
                List.of(
                        RedisKeyHelper.rtbResvKey(advId, reservationId),
                        RedisKeyHelper.balKey(advId),
                        RedisKeyHelper.advSpentKey(effectiveDate, advId),
                        RedisKeyHelper.campSpentKey(effectiveDate, advId, campaignId),
                        RedisKeyHelper.rtbExpKey(effectiveDate, advId)
                ),
                String.valueOf(clearingPriceMicros),
                expMember
        );
        redisTemplate.opsForZSet().remove(RedisKeyHelper.globalRtbWakeupKey(effectiveDate), expMember);

        if (raw == null || raw.size() < 4) {
            throw new IllegalStateException("Empty RTB commit Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        long surplus = ((Number) raw.get(1)).longValue();
        String state = String.valueOf(raw.get(2));
        long settled = ((Number) raw.get(3)).longValue();

        if (code == 1L) {
            metrics.recordRtbSecondPriceSaved(surplus);
            billingEngine.publishBillingPayloadReliably(
                    props.getKafka().getBillingTopic(),
                    new BillingMessagePayload(
                            reservationId,
                            advId,
                            campaignId,
                            effectiveDate,
                            eventType != null ? eventType : "CLICK",
                            settled,
                            true,
                            billingEngine.getNodeId(),
                            0L,
                            MDC.get(TraceIdFilter.MDC_TRACE_KEY)
                    )
            );
            return new CommitResult(true, state, settled, surplus);
        }
        return new CommitResult(code == 0L, state, settled, 0L);
    }

    @SuppressWarnings("unchecked")
    public CancelResult cancelOrExpire(String reservationId, long advertiserId, long campaignId,
                                       LocalDate bizDate, boolean expiredByWheel) {
        LocalDate effectiveDate = (bizDate != null) ? bizDate : LocalDate.now();
        String expMember = advertiserId + ":" + campaignId + ":" + reservationId;

        Timeout timer = pendingTimeouts.remove(reservationId);
        if (timer != null) {
            timer.cancel();
        }
        String targetState = expiredByWheel ? "EXPIRED" : "CANCELLED";
        List<Object> raw = redisTemplate.execute(
                rtbCancelScript,
                List.of(
                        RedisKeyHelper.rtbResvKey(advertiserId, reservationId),
                        RedisKeyHelper.balKey(advertiserId),
                        RedisKeyHelper.advSpentKey(effectiveDate, advertiserId),
                        RedisKeyHelper.campSpentKey(effectiveDate, advertiserId, campaignId),
                        RedisKeyHelper.rtbExpKey(effectiveDate, advertiserId)
                ),
                targetState,
                String.valueOf(RECORD_TTL_SECONDS),
                expMember
        );
        redisTemplate.opsForZSet().remove(RedisKeyHelper.globalRtbWakeupKey(effectiveDate), expMember);

        if (raw == null || raw.size() < 3) {
            throw new IllegalStateException("Empty RTB cancel Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        long released = ((Number) raw.get(1)).longValue();
        String state = String.valueOf(raw.get(2));
        return new CancelResult(code == 1L, state, released);
    }

    /**
     * Distributed L2 Crash-Safe RTB Reservation Reaper:
     * Reclaims frozen RTB auction funds if the gateway JVM holding the L1 HashedWheelTimer crashed (kill -9 / OOM).
     */
    @Scheduled(fixedDelay = 1000L)
    public long reapOrphanedRtbReservations() {
        return reapOrphanedRtbReservationsForDate(LocalDate.now(), props.getBilling().getRtbReaperGraceMs());
    }

    public long reapOrphanedRtbReservationsForDate(LocalDate bizDate, long graceMs) {
        long cutoffMs = System.currentTimeMillis() - Math.max(0L, graceMs);
        String wakeupKey = RedisKeyHelper.globalRtbWakeupKey(bizDate);
        Set<String> overdue;
        try {
            overdue = redisTemplate.opsForZSet().rangeByScore(wakeupKey, 0, cutoffMs);
        } catch (Exception e) {
            return 0L;
        }
        if (overdue == null || overdue.isEmpty()) {
            return 0L;
        }
        long totalReleased = 0L;
        for (String member : overdue) {
            String[] parts = member.split(":", 3);
            if (parts.length < 3) {
                redisTemplate.opsForZSet().remove(wakeupKey, member);
                continue;
            }
            long advId = Long.parseLong(parts[0]);
            long campId = Long.parseLong(parts[1]);
            String resvId = parts[2];
            try {
                CancelResult res = cancelOrExpire(resvId, advId, campId, bizDate, true);
                if (res.released()) {
                    totalReleased += res.releasedMicros();
                    log.info("L2 Durable RTB Reaper reclaimed {} micros from orphaned reservation {} (adv={}, camp={})",
                            res.releasedMicros(), resvId, advId, campId);
                }
            } catch (Exception e) {
                log.warn("Failed to reap orphaned RTB reservation {}: {}", member, e.getMessage());
            }
        }
        return totalReleased;
    }
}
