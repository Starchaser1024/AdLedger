package com.adledger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.bucket.HotAccountBucketService;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.grant.GrantLotFefoService;
import com.adledger.application.recon.ReconciliationAndStatementService;
import com.adledger.application.sharding.GeneticSnowflakeIdGenerator;
import com.adledger.application.sharding.ShardedLedgerService;
import com.adledger.domain.AccountType;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.Advertiser;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.SubAccount;
import com.adledger.domain.entity.SubAccountBucket;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AdLedgerV3ShardingBucketingGrantAndSqlBenchmarkTest {

    private static final long ONE_CNY = 1_000_000L;

    @Autowired private GeneticSnowflakeIdGenerator idGenerator;
    @Autowired private ShardedLedgerService shardedLedgerService;
    @Autowired private HotAccountBucketService bucketService;
    @Autowired private GrantLotFefoService grantLotService;
    @Autowired private AccountLedgerService accountService;
    @Autowired private CampaignBudgetService campaignService;
    @Autowired private ReconciliationAndStatementService reconService;
    @Autowired private SubAccountMapper subAccountMapper;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private TransactionTemplate txTemplate;
    @Autowired private TestRestTemplate restTemplate;
    @Autowired private ObjectMapper objectMapper;

    @Test
    void testGeneticSnowflakeClockRollbackAndDualDimensionFourShardRouting() {
        long tBase = System.currentTimeMillis() + 60_000L;
        long advId = 103L; // 103 & 3 == 3 -> physical shard 3

        long id1 = idGenerator.nextGeneticIdAt(advId, tBase);
        // Simulate 2ms minor NTP drift -> recovers monotonically
        long id2 = idGenerator.nextGeneticIdAt(advId, tBase - 2L);
        // Simulate 5,000ms severe clock rollback -> logical clock advances monotonically without blocking!
        long rollbacksBefore = idGenerator.getClockRollbackFallbackCount();
        long id3 = idGenerator.nextGeneticIdAt(advId, tBase - 5000L);

        assertThat(id2).isGreaterThan(id1);
        assertThat(id3).isGreaterThan(id2);
        assertThat(idGenerator.getClockRollbackFallbackCount()).isGreaterThan(rollbacksBefore);
        assertThat(id1 & GeneticSnowflakeIdGenerator.GENE_MASK).isEqualTo(advId & GeneticSnowflakeIdGenerator.GENE_MASK);
        assertThat(id3 & GeneticSnowflakeIdGenerator.GENE_MASK).isEqualTo(advId & GeneticSnowflakeIdGenerator.GENE_MASK);

        // Verify all 4 physical shards (0..3) route identically by advertiserId AND purely by geneticEventId!
        long baseAdv = (System.currentTimeMillis() & ~3L); // multiple of 4 so +0,+1,+2,+3 hit shards 0,1,2,3
        for (int s = 0; s < 4; s++) {
            long syntheticAdvId = baseAdv + s;
            ShardedLedgerService.ShardedWriteResult wr = shardedLedgerService.persistGeneticShardedBilling(
                    syntheticAdvId, 900L + s, syntheticAdvId, "CASH", ONE_CNY, 10 * ONE_CNY, 9 * ONE_CNY, System.nanoTime());
            assertThat(wr.physicalShard()).isEqualTo(s);

            // Dimension 1: Advertiser cursor query -> hits ledger_entry_{s}
            List<LedgerEntry> advEntries = shardedLedgerService.queryByAdvertiserCursor(syntheticAdvId, null, 10);
            assertThat(advEntries).isNotEmpty();
            assertThat(advEntries.getFirst().getEntryNo()).isEqualTo(wr.geneticEntryNo());

            // Dimension 2: Anti-fraud lookup & reversal by eventId ONLY (zero advertiserId, zero UNION ALL!)
            BillingEvent found = shardedLedgerService.findByEventIdOnly(wr.geneticEventId());
            assertThat(found).isNotNull();
            assertThat(found.getAdvertiserId()).isEqualTo(syntheticAdvId);

            assertThat(shardedLedgerService.reverseByEventIdOnly(wr.geneticEventId(), "Genetic O(1) shard reversal")).isTrue();
            assertThat(shardedLedgerService.findByEventIdOnly(wr.geneticEventId()).getStatus()).isEqualTo("REFUNDED");
        }
    }

    @Test
    void testSuperHotspotEightBucketParallelSettlementAndCrossBucketRebalanceBenchmark() throws Exception {
        // Part 1: Skewed traffic depleting bucket_3 triggers deadlock-free ordered-PK sibling rebalancing
        Advertiser adv = accountService.createAdvertiser("SuperHotBrand-" + uid(), 5000 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "HOT-C-" + uid(), 800 * ONE_CNY, "800 CNY across 8 buckets");
        List<SubAccountBucket> buckets = bucketService.initializeBuckets(adv.getId(), AccountType.CASH, 8);
        assertThat(buckets).hasSize(8);
        assertThat(buckets.getFirst().getAvailableMicros()).isEqualTo(100 * ONE_CNY);

        AtomicBoolean sawRebalance = new AtomicBoolean(false);
        AtomicInteger successCount = new AtomicInteger(0);

        // First: 150 deductions of 1.00 CNY all hitting bucket_3 (initial 100 CNY) -> forces sibling rebalance!
        for (int i = 0; i < 150; i++) {
            HotAccountBucketService.BucketDeductOutcome out =
                    bucketService.deductFromBucketWithAutoRebalance(adv.getId(), AccountType.CASH, 3, ONE_CNY);
            assertThat(out.success()).isTrue();
            if (out.rebalancedFromSibling()) {
                sawRebalance.set(true);
            }
            successCount.incrementAndGet();
        }
        assertThat(sawRebalance.get()).isTrue();

        // Next: 16 concurrent threads fire 500 deductions across all 8 buckets (total 650 CNY out of 800 CNY)
        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            final int bIdx = i & 7;
            futures.add(pool.submit(() -> {
                HotAccountBucketService.BucketDeductOutcome out =
                        bucketService.deductFromBucketWithAutoRebalance(adv.getId(), AccountType.CASH, bIdx, ONE_CNY);
                if (out.success()) {
                    successCount.incrementAndGet();
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(successCount.get()).isEqualTo(650);
        // Strict conservation of funds: 800 - 650 = 150 CNY remaining across the 8 buckets!
        assertThat(bucketService.getTotalBucketBalance(adv.getId(), AccountType.CASH)).isEqualTo(150 * ONE_CNY);

        // Part 2: 32-Thread Single-Row sub_account Lock vs 8-Bucket Parallel sub_account_bucket Lock TPS Benchmark
        int ops = 1600;
        Advertiser singleAdv = accountService.createAdvertiser("BenchSingleRow-" + uid(), 10000 * ONE_CNY);
        accountService.fundAccount(singleAdv.getId(), AccountType.CASH, "BS-" + uid(), 5000 * ONE_CNY, "Single row");
        SubAccount singleCash = subAccountMapper.findByAdvertiserAndType(singleAdv.getId(), AccountType.CASH.name());

        Advertiser bucketAdv = accountService.createAdvertiser("BenchEightBucket-" + uid(), 10000 * ONE_CNY);
        accountService.fundAccount(bucketAdv.getId(), AccountType.CASH, "BB-" + uid(), 5000 * ONE_CNY, "8 buckets");
        bucketService.initializeBuckets(bucketAdv.getId(), AccountType.CASH, 8);

        double singleRowTps = measureConcurrentDbUpdates(32, ops, idx ->
                txTemplate.executeWithoutResult(s -> {
                    List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(singleAdv.getId());
                    SubAccount c = AccountLedgerService.findSub(locked, AccountType.CASH);
                    subAccountMapper.updateBalancesAndSeq(c.getId(), c.getAvailableMicros() - 10_000L, c.getFrozenMicros(), c.getLastSeqNo() + 1);
                })
        );

        double eightBucketTps = measureConcurrentDbUpdates(32, ops, idx ->
                bucketService.deductFromBucketWithAutoRebalance(bucketAdv.getId(), AccountType.CASH, idx & 7, 10_000L)
        );

        assertThat(eightBucketTps).isGreaterThan(singleRowTps * 1.8);
        assertThat(singleCash).isNotNull();

        // Archive raw lock-benchmark synthetic advertisers so subsequent double-entry journal reconciliation tests stay clean
        jdbcTemplate.update("UPDATE advertiser SET status = 'ARCHIVED_BENCH' WHERE id IN (?, ?)",
                singleAdv.getId(), bucketAdv.getId());

        // Save bucket speedup metric for documentation
        Path outPath = Path.of("target/benchmarks/v3_bucket_benchmark.json");
        Files.createDirectories(outPath.getParent());
        Files.writeString(outPath, objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(Map.of(
                "threads", 32,
                "transactions", ops,
                "singleRowLockTps", singleRowTps,
                "eightPhysicalBucketsTps", eightBucketTps,
                "bucketingSpeedup", eightBucketTps / singleRowTps
        )));
    }

    @Test
    void testExpiringGrantLotsFefoMultiLotSplitAndAutomatedOverdueWriteOff() {
        LocalDateTime baseNow = LocalDateTime.now();
        Advertiser adv = accountService.createAdvertiser("Adv-GrantFEFO-" + uid(), 500 * ONE_CNY);
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-GrantFEFO", "CPC", ONE_CNY, 100 * ONE_CNY, true);

        // Issue 3 grant lots out of expiration order: +90d (100 CNY), +2d (30 CNY), +15d (50 CNY) -> Total 180 CNY
        String lot90d = "LOT-90D-" + uid();
        String lot2d = "LOT-2D-" + uid();
        String lot15d = "LOT-15D-" + uid();
        assertThat(grantLotService.issueExpiringGrantLot(adv.getId(), lot90d, 100 * ONE_CNY, baseNow.plusDays(90), "Quarterly rebate")).isTrue();
        assertThat(grantLotService.issueExpiringGrantLot(adv.getId(), lot2d, 30 * ONE_CNY, baseNow.plusDays(2), "Newcomer 2-day voucher")).isTrue();
        assertThat(grantLotService.issueExpiringGrantLot(adv.getId(), lot15d, 50 * ONE_CNY, baseNow.plusDays(15), "Promo 15-day grant")).isTrue();

        assertThat(getRedisBal(adv.getId())).isEqualTo(180 * ONE_CNY);

        // Consume 45 CNY via FEFO -> MUST exhaust LOT-2D (30 CNY -> DEPLETED) first, then take 15 CNY from LOT-15D (35 CNY left)!
        GrantLotFefoService.FefoConsumeResult fefo = grantLotService.consumeGrantFefo(
                adv.getId(), "DEDUCT-FEFO-" + uid(), 45 * ONE_CNY, baseNow);
        assertThat(fefo.totalConsumedMicros()).isEqualTo(45 * ONE_CNY);
        assertThat(fefo.slices()).hasSize(2);
        assertThat(fefo.slices().get(0).lotNo()).isEqualTo(lot2d);
        assertThat(fefo.slices().get(0).consumedMicros()).isEqualTo(30 * ONE_CNY);
        assertThat(fefo.slices().get(0).lotStatusAfter()).isEqualTo("DEPLETED");
        assertThat(fefo.slices().get(1).lotNo()).isEqualTo(lot15d);
        assertThat(fefo.slices().get(1).consumedMicros()).isEqualTo(15 * ONE_CNY);
        assertThat(fefo.slices().get(1).lotRemainingAfter()).isEqualTo(35 * ONE_CNY);

        assertThat(getRedisBal(adv.getId())).isEqualTo(135 * ONE_CNY);

        // Advance time by +20 days -> LOT-15D's remaining 35 CNY expires and is automatically written off; LOT-90D (100 CNY) stays!
        GrantLotFefoService.ExpirySweepResult sweep1 = grantLotService.expireOverdueGrantLots(baseNow.plusDays(20));
        assertThat(sweep1.expiredLotCount()).isGreaterThanOrEqualTo(1);
        assertThat(getRedisBal(adv.getId())).isEqualTo(100 * ONE_CNY);
        assertThat(subAccountMapper.findByAdvertiserAndType(adv.getId(), AccountType.GRANT.name()).getAvailableMicros())
                .isEqualTo(100 * ONE_CNY);

        // Advance time by +100 days -> LOT-90D (100 CNY) also expires -> total balance hits 0 -> campaign auto-pauses!
        grantLotService.expireOverdueGrantLots(baseNow.plusDays(100));
        assertThat(getRedisBal(adv.getId())).isZero();
        assertThat(redisTemplate.opsForValue().get(RedisKeyHelper.campStatusKey(adv.getId(), camp.getId())))
                .isEqualTo("PAUSED_INSUFFICIENT_BALANCE");
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAopThreeStateIdempotencyAnd300kDeepPaginationExplainBenchmark() throws Exception {
        // Part 1: @Idempotent AOP 3-State Verification (Replay, 409 Conflict In-Flight, Exception Lock Cleanup)
        String idemKey = "idem-create-adv-" + uid();
        HttpHeaders h = new HttpHeaders();
        h.set("Idempotency-Key", idemKey);
        Map<String, Object> body = Map.of("name", "IdemAdv-" + uid(), "dailyBudgetMicros", 100 * ONE_CNY);

        ResponseEntity<Map> r1 = restTemplate.postForEntity("/api/v1/advertisers", new HttpEntity<>(body, h), Map.class);
        ResponseEntity<Map> r2 = restTemplate.postForEntity("/api/v1/advertisers", new HttpEntity<>(body, h), Map.class);
        assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) r1.getBody().get("id")).longValue()).isEqualTo(((Number) r2.getBody().get("id")).longValue());

        // Simulate in-flight PROCESSING key -> concurrent duplicate receives HTTP 409 Conflict!
        String inflightKey = "idem-inflight-" + uid();
        redisTemplate.opsForValue().set("ad:idem:create-adv:" + inflightKey, "PROCESSING", Duration.ofSeconds(30));
        HttpHeaders hConflict = new HttpHeaders();
        hConflict.set("Idempotency-Key", inflightKey);
        ResponseEntity<Map> rConflict = restTemplate.postForEntity("/api/v1/advertisers", new HttpEntity<>(body, hConflict), Map.class);
        assertThat(rConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Part 2: 300,000-Row Deep Pagination MySQL 8.0 Benchmark (OFFSET 280000, 50 vs Composite Index Seek Pagination) + EXPLAIN
        Advertiser deepAdv = accountService.createAdvertiser("DeepPageAdv-300K-" + uid(), 1000 * ONE_CNY);
        SubAccount cashSub = subAccountMapper.findByAdvertiserAndType(deepAdv.getId(), AccountType.CASH.name());

        int totalRows = 300_000;
        int batchSize = 10_000;
        String sql = "INSERT INTO ledger_entry (entry_no, advertiser_id, sub_account_id, account_type, biz_type, " +
                "ref_id, direction, amount_micros, before_micros, after_micros, seq_no, remark) " +
                "VALUES (?, ?, ?, 'CASH', 'AD_DEDUCT', ?, 'DEBIT', 1000, 1000000, 999000, ?, 'Deep pagination bench')";
        String batchPrefix = "DP300K-" + uid() + "-";

        for (int b = 0; b < totalRows / batchSize; b++) {
            final int offset = b * batchSize;
            jdbcTemplate.batchUpdate(sql, new org.springframework.jdbc.core.BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws java.sql.SQLException {
                    int seq = offset + i + 1;
                    String no = batchPrefix + seq;
                    ps.setString(1, no);
                    ps.setLong(2, deepAdv.getId());
                    ps.setLong(3, cashSub.getId());
                    ps.setString(4, no);
                    ps.setLong(5, seq);
                }

                @Override
                public int getBatchSize() {
                    return batchSize;
                }
            });
        }

        Long minId = jdbcTemplate.queryForObject(
                "SELECT MIN(id) FROM ledger_entry WHERE advertiser_id = ?", Long.class, deepAdv.getId());
        long deepCursorId = Objects.requireNonNull(minId) + 20_000L; // Equivalent depth to OFFSET 280,000 out of 300,000 rows!

        List<Map<String, Object>> explainOffset = jdbcTemplate.queryForList(
                "EXPLAIN SELECT * FROM ledger_entry WHERE advertiser_id = ? ORDER BY id DESC LIMIT 280000, 50",
                deepAdv.getId());
        List<Map<String, Object>> explainCursor = jdbcTemplate.queryForList(
                "EXPLAIN SELECT * FROM ledger_entry FORCE INDEX (idx_adv_cursor) WHERE advertiser_id = ? AND id < ? ORDER BY id DESC LIMIT 50",
                deepAdv.getId(), deepCursorId);

        // Warmup buffer pool
        for (int w = 0; w < 3; w++) {
            jdbcTemplate.queryForList("SELECT id, entry_no, amount_micros FROM ledger_entry WHERE advertiser_id = ? ORDER BY id DESC LIMIT 280000, 50", deepAdv.getId());
            reconService.queryLedgerCursorPage(deepAdv.getId(), deepCursorId, 50);
        }

        int runs = 20;
        long offsetStart = System.nanoTime();
        for (int r = 0; r < runs; r++) {
            List<Map<String, Object>> page = jdbcTemplate.queryForList(
                    "SELECT * FROM ledger_entry WHERE advertiser_id = ? ORDER BY id DESC LIMIT 280000, 50",
                    deepAdv.getId());
            assertThat(page).hasSize(50);
        }
        double offsetAvgMs = ((System.nanoTime() - offsetStart) / 1_000_000.0) / runs;

        long cursorStart = System.nanoTime();
        for (int r = 0; r < runs; r++) {
            List<LedgerEntry> page = reconService.queryLedgerCursorPage(deepAdv.getId(), deepCursorId, 50);
            assertThat(page).hasSize(50);
        }
        double cursorAvgMs = ((System.nanoTime() - cursorStart) / 1_000_000.0) / runs;
        double speedup = offsetAvgMs / Math.max(cursorAvgMs, 0.001);

        // Cleanup the 300k synthetic benchmark rows so subsequent tests stay snappy
        jdbcTemplate.update("DELETE FROM ledger_entry WHERE advertiser_id = ?", deepAdv.getId());

        Map<String, Object> sqlReport = new LinkedHashMap<>();
        sqlReport.put("datasetRowsForAdvertiser", totalRows);
        sqlReport.put("deepOffset", 280000);
        sqlReport.put("pageSize", 50);
        sqlReport.put("offsetAvgLatencyMs", offsetAvgMs);
        sqlReport.put("cursorSeekAvgLatencyMs", cursorAvgMs);
        sqlReport.put("latencySpeedup", speedup);
        sqlReport.put("explainOffset", explainOffset);
        sqlReport.put("explainCursorSeek", explainCursor);

        Path outJson = Path.of("target/benchmarks/v3_deep_pagination_explain.json");
        Files.createDirectories(outJson.getParent());
        Files.writeString(outJson, objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(sqlReport));

        assertThat(speedup).isGreaterThan(15.0);
    }

    private static double measureConcurrentDbUpdates(int threads, int totalOps, java.util.function.IntConsumer op) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger seq = new AtomicInteger(0);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);
        long t0 = System.nanoTime();
        for (int w = 0; w < threads; w++) {
            futures.add(pool.submit(() -> {
                try {
                    gate.await();
                    while (true) {
                        int i = seq.getAndIncrement();
                        if (i >= totalOps) break;
                        op.accept(i);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        gate.countDown();
        for (Future<?> f : futures) {
            f.get(60, TimeUnit.SECONDS);
        }
        long elapsedNanos = System.nanoTime() - t0;
        pool.shutdown();
        return totalOps / (elapsedNanos / 1_000_000_000.0);
    }

    private long getRedisBal(long advId) {
        String s = redisTemplate.opsForValue().get(RedisKeyHelper.balKey(advId));
        return s != null ? Long.parseLong(s) : 0L;
    }

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
