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
import org.slf4j.MDC;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * RTB Two-Phase Quota Reservation Engine (TCC Try-Confirm-Cancel):
 * - Try (reserve): Freezes maxBidMicros upon ad auction win + schedules O(1) Netty HashedWheelTimer auto-expiration
 * - Confirm (commit): Settles GSP second-price clearingPriceMicros upon click/impression, immediately refunding (maxBid - clearing) surplus
 * - Cancel (cancel / wheel timeout): Releases frozen maxBidMicros with Empty-Rollback & Anti-Hanging protection
 */
@Service
public class RtbTwoPhaseReservationService {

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

    @SuppressWarnings("unchecked")
    public ReserveResult reserve(String reservationId, long campaignId, long maxBidMicros,
                                 Long customTtlMs, LocalDate bizDate) {
        LocalDate effectiveDate = (bizDate != null) ? bizDate : LocalDate.now();
        CampaignStatusCache.CampaignSnapshot camp = statusCache.getCampaign(campaignId);
        if (camp == null) {
            return new ReserveResult(false, "CAMPAIGN_NOT_FOUND", 0L);
        }
        List<Object> raw = redisTemplate.execute(
                rtbReserveScript,
                List.of(
                        RedisKeyHelper.balKey(camp.advertiserId()),
                        RedisKeyHelper.advSpentKey(effectiveDate, camp.advertiserId()),
                        RedisKeyHelper.advCapKey(camp.advertiserId()),
                        RedisKeyHelper.campSpentKey(effectiveDate, campaignId),
                        RedisKeyHelper.campCapKey(campaignId),
                        RedisKeyHelper.campStatusKey(campaignId),
                        RedisKeyHelper.rtbResvKey(reservationId)
                ),
                String.valueOf(maxBidMicros),
                String.valueOf(camp.advertiserId()),
                String.valueOf(campaignId),
                effectiveDate.toString(),
                String.valueOf(RECORD_TTL_SECONDS)
        );
        if (raw == null || raw.size() < 2) {
            throw new IllegalStateException("Empty RTB reserve Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        String state = String.valueOf(raw.get(1));
        if (code == 1L) {
            long ttlMs = (customTtlMs != null && customTtlMs > 0)
                    ? customTtlMs : props.getBilling().getRtbReservationTtlMs();
            Timeout handle = timingWheel.newTimeout(t -> {
                pendingTimeouts.remove(reservationId);
                cancelOrExpire(reservationId, camp.advertiserId(), campaignId, effectiveDate, true);
            }, ttlMs, TimeUnit.MILLISECONDS);
            pendingTimeouts.put(reservationId, handle);
            return new ReserveResult(true, state, maxBidMicros);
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

        Timeout timer = pendingTimeouts.remove(reservationId);
        if (timer != null) {
            timer.cancel();
        }

        List<Object> raw = redisTemplate.execute(
                rtbCommitScript,
                List.of(
                        RedisKeyHelper.rtbResvKey(reservationId),
                        RedisKeyHelper.balKey(camp.advertiserId()),
                        RedisKeyHelper.advSpentKey(effectiveDate, camp.advertiserId()),
                        RedisKeyHelper.campSpentKey(effectiveDate, campaignId)
                ),
                String.valueOf(clearingPriceMicros)
        );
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
                            camp.advertiserId(),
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
        Timeout timer = pendingTimeouts.remove(reservationId);
        if (timer != null) {
            timer.cancel();
        }
        String targetState = expiredByWheel ? "EXPIRED" : "CANCELLED";
        List<Object> raw = redisTemplate.execute(
                rtbCancelScript,
                List.of(
                        RedisKeyHelper.rtbResvKey(reservationId),
                        RedisKeyHelper.balKey(advertiserId),
                        RedisKeyHelper.advSpentKey(effectiveDate, advertiserId),
                        RedisKeyHelper.campSpentKey(effectiveDate, campaignId)
                ),
                targetState,
                String.valueOf(RECORD_TTL_SECONDS)
        );
        if (raw == null || raw.size() < 3) {
            throw new IllegalStateException("Empty RTB cancel Lua response");
        }
        long code = ((Number) raw.get(0)).longValue();
        long released = ((Number) raw.get(1)).longValue();
        String state = String.valueOf(raw.get(2));
        return new CancelResult(code == 1L, state, released);
    }
}
