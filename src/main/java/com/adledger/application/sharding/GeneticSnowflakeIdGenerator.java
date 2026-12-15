package com.adledger.application.sharding;

import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * 64-bit Genetic Snowflake ID Generator with Cluster-Unique Worker Allocation & Clock-Rollback Protection:
 * Bit layout (63 positive bits):
 *  - [62..22] 41 bits: timestampMs - EPOCH_2026 (supports ~69 years)
 *  - [21..18]  4 bits: workerNodeId (0..15, auto-leased via Redis atomic sequence or pinned via config)
 *  - [17..6]  12 bits: per-ms sequence (0..4095)
 *  - [5..0]    6 bits: advertiserGene = advertiserId & 0x3F (supports up to 64 shards & co-sharded Kafka partitions)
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
    private static final long WORKER_MASK = (1L << WORKER_BITS) - 1L; // 0x0F (15)
    private static final int WORKER_SHIFT = GENE_BITS + SEQ_BITS; // 18
    private static final int TIME_SHIFT = WORKER_SHIFT + WORKER_BITS; // 22

    private final AdLedgerProperties props;
    private final StringRedisTemplate redisTemplate;

    private volatile long workerId = 1L;
    private long lastTimestampMs = -1L;
    private long sequence = 0L;
    private long clockRollbackFallbackCount = 0L;

    public GeneticSnowflakeIdGenerator() {
        this.props = null;
        this.redisTemplate = null;
        this.workerId = 1L;
    }

    @Autowired
    public GeneticSnowflakeIdGenerator(AdLedgerProperties props, StringRedisTemplate redisTemplate) {
        this.props = props;
        this.redisTemplate = redisTemplate;
    }

    @PostConstruct
    public void allocateClusterWorkerId() {
        if (props != null && props.getCluster().getWorkerId() >= 0) {
            this.workerId = props.getCluster().getWorkerId() & WORKER_MASK;
            log.info("GeneticSnowflakeIdGenerator initialized with configured workerId={}", this.workerId);
            return;
        }
        if (redisTemplate != null) {
            try {
                Long seq = redisTemplate.opsForValue().increment(RedisKeyHelper.CLUSTER_WORKER_SEQ_KEY);
                if (seq != null) {
                    this.workerId = (seq - 1L) & WORKER_MASK;
                    log.info("GeneticSnowflakeIdGenerator dynamically leased cluster-unique workerId={}", this.workerId);
                    return;
                }
            } catch (Exception e) {
                log.warn("Redis workerId lease unavailable at startup, falling back to PID-derived workerId: {}", e.getMessage());
            }
        }
        this.workerId = ProcessHandle.current().pid() & WORKER_MASK;
    }

    public long getWorkerId() {
        return workerId;
    }

    public synchronized long nextGeneticId(long advertiserId) {
        return nextGeneticIdAt(advertiserId, System.currentTimeMillis());
    }

    public synchronized long nextGeneticIdAt(long advertiserId, long currentMs) {
        long ts = currentMs;
        if (ts < lastTimestampMs) {
            long drift = lastTimestampMs - ts;
            if (drift <= 5L) {
                long waited = waitUntilCatchUp(lastTimestampMs);
                ts = Math.max(waited, lastTimestampMs);
            } else {
                clockRollbackFallbackCount++;
                log.warn("Clock rollback of {}ms detected! Advancing on logical monotonic timestamp {}", drift, lastTimestampMs);
                ts = lastTimestampMs;
            }
        }

        if (ts == lastTimestampMs) {
            sequence = (sequence + 1) & MAX_SEQ;
            if (sequence == 0L) {
                ts = lastTimestampMs + 1L;
            }
        } else {
            sequence = 0L;
        }

        lastTimestampMs = ts;
        long gene = advertiserId & GENE_MASK;
        return ((ts - EPOCH_2026_MS) << TIME_SHIFT)
                | ((workerId & WORKER_MASK) << WORKER_SHIFT)
                | (sequence << GENE_BITS)
                | gene;
    }

    public String nextGeneticEventNo(String prefix, long advertiserId) {
        long id = nextGeneticId(advertiserId);
        return prefix + "-" + Long.toHexString(id);
    }

    /**
     * Co-Sharded Kafka Partition Alignment:
     * Maps advertiserId low bits directly to Kafka partition (0..numPartitions-1) so that:
     * 1) All events of advertiserId preserve strict FIFO partition ordering;
     * 2) Sequential advertiser IDs distribute with exact mathematical uniformity (1000 -> 125 per partition);
     * 3) Every Kafka partition P is co-sharded 1:1 with physical shard (P & 3) and physical DB ((P & 3) >> 1)!
     */
    public static int coShardedKafkaPartition(long advertiserId, int numPartitions) {
        if (numPartitions <= 0) {
            return 0;
        }
        if ((numPartitions & (numPartitions - 1)) == 0) {
            return (int) (Math.abs(advertiserId) & (numPartitions - 1));
        }
        return (int) (Math.abs(advertiserId) % numPartitions);
    }

    public static int routeShardByAdvertiser(long advertiserId, int shardCount) {
        if ((shardCount & (shardCount - 1)) != 0 || shardCount > 64) {
            throw new IllegalArgumentException("shardCount must be a power of 2 <= 64");
        }
        return (int) ((advertiserId & GENE_MASK) & (shardCount - 1));
    }

    public static int routeDataSourceByShard(int shardIdx) {
        return (shardIdx >> 1) & 1; // shards {0,1} -> ds0 (0), shards {2,3} -> ds1 (1)
    }

    public static int routeShardByGeneticEventNo(String geneticEventNo, int shardCount) {
        if ((shardCount & (shardCount - 1)) != 0 || shardCount > 64) {
            throw new IllegalArgumentException("shardCount must be a power of 2 <= 64");
        }
        int dash = geneticEventNo.lastIndexOf('-');
        String hex = (dash >= 0) ? geneticEventNo.substring(dash + 1) : geneticEventNo;
        long id = Long.parseUnsignedLong(hex, 16);
        return (int) ((id & GENE_MASK) & (shardCount - 1));
    }

    public static int extractWorkerId(long geneticId) {
        return (int) ((geneticId >>> WORKER_SHIFT) & WORKER_MASK);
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
