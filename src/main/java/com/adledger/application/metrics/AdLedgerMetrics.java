package com.adledger.application.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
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
    private final LongAdder deadLeaseReapedMicros = new LongAdder();
    private final LongAdder fencedSplitBrainDrops = new LongAdder();
    private final LongAdder kafkaOutboxFallbacks = new LongAdder();
    private final LongAdder dltPoisonIsolated = new LongAdder();
    private final LongAdder rtbSecondPriceSavedMicros = new LongAdder();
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
    private final Counter deadLeaseReapedCounter;
    private final Counter fencedDropsCounter;
    private final Counter dltCounter;

    public AdLedgerMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.chargedMicrosCounter = Counter.builder("adledger_billing_charged_micros_total").register(registry);
        this.overdeliveryMicrosCounter = Counter.builder("adledger_billing_overdelivery_comp_micros_total").register(registry);
        this.refundCounter = Counter.builder("adledger_antifraud_refund_total").register(registry);
        this.reconDiffCounter = Counter.builder("adledger_recon_diff_total").register(registry);
        this.deadLeaseReapedCounter = Counter.builder("adledger_lease_reaped_micros_total").register(registry);
        this.fencedDropsCounter = Counter.builder("adledger_fenced_splitbrain_drops_total").register(registry);
        this.dltCounter = Counter.builder("adledger_kafka_dlt_isolated_total").register(registry);

        // Register zero-allocation LongAdder gauges for Prometheus & Grafana live dashboard panels
        Gauge.builder("adledger_lease_local_hits_gauge", leaseHitCount, LongAdder::sum).register(registry);
        Gauge.builder("adledger_lease_acquires_gauge", leaseAcquireCount, LongAdder::sum).register(registry);
        Gauge.builder("adledger_central_lua_hits_gauge", centralLuaHitCount, LongAdder::sum).register(registry);
        Gauge.builder("adledger_emergency_fallbacks_gauge", emergencyFallbackCount, LongAdder::sum).register(registry);
        Gauge.builder("adledger_kafka_outbox_fallbacks_gauge", kafkaOutboxFallbacks, LongAdder::sum).register(registry);
        Gauge.builder("adledger_rtb_second_price_saved_micros_gauge", rtbSecondPriceSavedMicros, LongAdder::sum).register(registry);
        Gauge.builder("adledger_microbatch_flushes_gauge", microBatchFlushes, LongAdder::sum).register(registry);
        Gauge.builder("adledger_microbatch_events_gauge", microBatchEvents, LongAdder::sum).register(registry);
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

    public void recordDeadLeaseReaped(long micros) {
        if (micros > 0) {
            deadLeaseReapedMicros.add(micros);
            deadLeaseReapedCounter.increment(micros);
        }
    }

    public void recordFencedSplitBrainDrop() {
        fencedSplitBrainDrops.increment();
        fencedDropsCounter.increment();
    }

    public void recordKafkaOutboxFallback() {
        kafkaOutboxFallbacks.increment();
    }

    public void recordDltPoisonIsolated() {
        dltPoisonIsolated.increment();
        dltCounter.increment();
    }

    public void recordRtbSecondPriceSaved(long surplusMicros) {
        if (surplusMicros > 0) {
            rtbSecondPriceSavedMicros.add(surplusMicros);
        }
    }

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
        deadLeaseReapedMicros.reset();
        fencedSplitBrainDrops.reset();
        kafkaOutboxFallbacks.reset();
        dltPoisonIsolated.reset();
        rtbSecondPriceSavedMicros.reset();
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
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("leaseLocalHits", leaseHitCount.sum());
        m.put("leaseAcquires", leaseAcquireCount.sum());
        m.put("centralLuaHits", centralLuaHitCount.sum());
        m.put("emergencyFallbacks", emergencyFallbackCount.sum());
        m.put("deadLeaseReapedMicros", deadLeaseReapedMicros.sum());
        m.put("fencedSplitBrainDrops", fencedSplitBrainDrops.sum());
        m.put("kafkaOutboxFallbacks", kafkaOutboxFallbacks.sum());
        m.put("dltPoisonIsolated", dltPoisonIsolated.sum());
        m.put("rtbSecondPriceSavedMicros", rtbSecondPriceSavedMicros.sum());
        m.put("dbTxFlushes", flushes);
        m.put("settledEvents", events);
        m.put("microBatchFlushes", flushes);
        m.put("microBatchEvents", events);
        m.put("microBatchCompressionRatio", compressionRatio);
        m.put("totalChargedMicros", charged);
        m.put("totalOverdeliveryCompMicros", comp);
        m.put("overdeliveryRatePct", overdeliveryRatePct);
        m.put("totalRefunds", totalRefundCount.sum());
        m.put("totalReconDiffs", totalReconDiffCount.sum());
        return m;
    }
}
