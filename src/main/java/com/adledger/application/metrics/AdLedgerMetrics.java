package com.adledger.application.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Component
public class AdLedgerMetrics {

    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, Counter> reqCounters = new ConcurrentHashMap<>();

    private final LongAdder leaseHitCount = new LongAdder();
    private final LongAdder leaseAcquireCount = new LongAdder();
    private final LongAdder centralLuaHitCount = new LongAdder();
    private final LongAdder emergencyFallbackCount = new LongAdder();
    private final LongAdder microBatchFlushes = new LongAdder();
    private final LongAdder microBatchEvents = new LongAdder();
    private final LongAdder totalChargedMicros = new LongAdder();
    private final LongAdder totalOverdeliveryCompMicros = new LongAdder();
    private final LongAdder totalRefundCount = new LongAdder();
    private final LongAdder totalReconDiffCount = new LongAdder();

    private final Counter chargedMicrosCounter;
    private final Counter overdeliveryMicrosCounter;
    private final Counter refundCounter;
    private final Counter reconDiffCounter;

    public AdLedgerMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.chargedMicrosCounter = Counter.builder("adledger_billing_charged_micros_total").register(registry);
        this.overdeliveryMicrosCounter = Counter.builder("adledger_billing_overdelivery_comp_micros_total").register(registry);
        this.refundCounter = Counter.builder("adledger_antifraud_refund_total").register(registry);
        this.reconDiffCounter = Counter.builder("adledger_recon_diff_total").register(registry);
    }

    public void recordBillingRequest(String mode, String outcome) {
        String key = mode + ":" + outcome;
        reqCounters.computeIfAbsent(key, k ->
                Counter.builder("adledger_billing_requests_total")
                        .tag("mode", mode)
                        .tag("outcome", outcome)
                        .register(registry)
        ).increment();
    }

    public void recordLeaseLocalHit() { leaseHitCount.increment(); }
    public void recordLeaseAcquire() { leaseAcquireCount.increment(); }
    public void recordCentralLuaHit() { centralLuaHitCount.increment(); }
    public void recordEmergencyFallback() { emergencyFallbackCount.increment(); }

    public void recordMicroBatchFlush(int eventCount, long chargedMicros, long compMicros) {
        microBatchFlushes.increment();
        microBatchEvents.add(eventCount);
        if (chargedMicros > 0) {
            totalChargedMicros.add(chargedMicros);
            chargedMicrosCounter.increment(chargedMicros);
        }
        if (compMicros > 0) {
            totalOverdeliveryCompMicros.add(compMicros);
            overdeliveryMicrosCounter.increment(compMicros);
        }
    }

    public void recordRefund() {
        totalRefundCount.increment();
        refundCounter.increment();
    }

    public void recordReconDiff(int count) {
        if (count > 0) {
            totalReconDiffCount.add(count);
            reconDiffCounter.increment(count);
        }
    }

    public void resetLocalCounters() {
        leaseHitCount.reset();
        leaseAcquireCount.reset();
        centralLuaHitCount.reset();
        emergencyFallbackCount.reset();
        microBatchFlushes.reset();
        microBatchEvents.reset();
        totalChargedMicros.reset();
        totalOverdeliveryCompMicros.reset();
        totalRefundCount.reset();
        totalReconDiffCount.reset();
    }

    public Map<String, Object> snapshot() {
        long flushes = microBatchFlushes.sum();
        long events = microBatchEvents.sum();
        long charged = totalChargedMicros.sum();
        long comp = totalOverdeliveryCompMicros.sum();
        double compressionRatio = flushes > 0 ? (double) events / flushes : 0.0;
        double overdeliveryRatePct = charged > 0 ? (100.0 * comp / charged) : 0.0;
        return Map.of(
                "leaseLocalHits", leaseHitCount.sum(),
                "leaseAcquires", leaseAcquireCount.sum(),
                "centralLuaHits", centralLuaHitCount.sum(),
                "emergencyFallbacks", emergencyFallbackCount.sum(),
                "dbTxFlushes", flushes,
                "settledEvents", events,
                "microBatchCompressionRatio", compressionRatio,
                "totalAdvertiserChargedMicros", charged,
                "totalPlatformOverdeliveryCompMicros", comp,
                "overdeliveryRatePct", overdeliveryRatePct
        );
    }
}
