package com.adledger.application.sharding;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 64-bit Genetic Snowflake ID Generator with Clock-Rollback Protection:
 * Bit layout (63 positive bits):
 *  - [62..22] 41 bits: timestampMs - EPOCH_2026 (supports ~69 years)
 *  - [21..18]  4 bits: workerNodeId (0..15)
 *  - [17..6]  12 bits: per-ms sequence (0..4095)
 *  - [5..0]    6 bits: advertiserGene = advertiserId & 0x3F (supports up to 64 shards with O(1) dual routing)
 */
@Component
public class GeneticSnowflakeIdGenerator {

    private static final Logger log = LoggerFactory.getLogger(GeneticSnowflakeIdGenerator.class);

    public static final long EPOCH_2026_MS = 1767225600000L; // 2026-01-01T00:00:00Z
    public static final int GENE_BITS = 6;
    public static final long GENE_MASK = (1L << GENE_BITS) - 1L; // 0x3F (63)
    private static final int SEQ_BITS = 12;
    private static final long MAX_SEQ = (1L << SEQ_BITS) - 1L; // 4095
    private static final int WORKER_BITS = 4;
    private static final int WORKER_SHIFT = GENE_BITS + SEQ_BITS; // 18
    private static final int TIME_SHIFT = WORKER_SHIFT + WORKER_BITS; // 22

    private final long workerId = 1L;
    private long lastTimestampMs = -1L;
    private long sequence = 0L;
    private long clockRollbackFallbackCount = 0L;

    public synchronized long nextGeneticId(long advertiserId) {
        return nextGeneticIdAt(advertiserId, System.currentTimeMillis());
    }

    /**
     * Package-visible clock-injectable method so unit/integration tests can deterministically verify
     * both <=5ms spin-wait recovery and >5ms severe clock-rollback logical clock advancement!
     */
    public synchronized long nextGeneticIdAt(long advertiserId, long currentMs) {
        long ts = currentMs;
        if (ts < lastTimestampMs) {
            long drift = lastTimestampMs - ts;
            if (drift <= 5L) {
                // Minor NTP micro-drift (<= 5ms): wait briefly for physical wall clock to catch up
                long waited = waitUntilCatchUp(lastTimestampMs);
                ts = Math.max(waited, lastTimestampMs);
            } else {
                // Severe clock rollback (> 5ms): never block live billing traffic; advance logical clock monotonically
                clockRollbackFallbackCount++;
                log.warn("Clock rollback of {}ms detected! Advancing on logical monotonic timestamp {}", drift, lastTimestampMs);
                ts = lastTimestampMs;
            }
        }

        if (ts == lastTimestampMs) {
            sequence = (sequence + 1) & MAX_SEQ;
            if (sequence == 0L) {
                // Per-ms sequence exhausted (4,096 IDs in 1ms) -> advance logical millisecond
                ts = lastTimestampMs + 1L;
            }
        } else {
            sequence = 0L;
        }

        lastTimestampMs = ts;
        long gene = advertiserId & GENE_MASK;
        return ((ts - EPOCH_2026_MS) << TIME_SHIFT)
                | (workerId << WORKER_SHIFT)
                | (sequence << GENE_BITS)
                | gene;
    }

    public String nextGeneticEventNo(String prefix, long advertiserId) {
        long id = nextGeneticId(advertiserId);
        return prefix + "-" + Long.toHexString(id);
    }

    public static int routeShardByAdvertiser(long advertiserId, int shardCount) {
        if ((shardCount & (shardCount - 1)) != 0 || shardCount > 64) {
            throw new IllegalArgumentException("shardCount must be a power of 2 <= 64");
        }
        return (int) ((advertiserId & GENE_MASK) & (shardCount - 1));
    }

    /**
     * Extracts the embedded 6-bit advertiser gene directly from a genetic eventId / entryNo
     * WITHOUT needing advertiserId — eliminating scatter-gather broadcast queries across shards!
     */
    public static int routeShardByGeneticEventNo(String geneticEventNo, int shardCount) {
        if ((shardCount & (shardCount - 1)) != 0 || shardCount > 64) {
            throw new IllegalArgumentException("shardCount must be a power of 2 <= 64");
        }
        int dash = geneticEventNo.lastIndexOf('-');
        String hex = (dash >= 0) ? geneticEventNo.substring(dash + 1) : geneticEventNo;
        long id = Long.parseUnsignedLong(hex, 16);
        return (int) ((id & GENE_MASK) & (shardCount - 1));
    }

    public synchronized long getClockRollbackFallbackCount() {
        return clockRollbackFallbackCount;
    }

    private static long waitUntilCatchUp(long targetMs) {
        long now = System.currentTimeMillis();
        int spins = 0;
        while (now < targetMs && spins < 6) {
            try {
                Thread.sleep(1L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            now = System.currentTimeMillis();
            spins++;
        }
        return now;
    }
}
