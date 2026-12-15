import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real 10,000,000-Row (10 Million Rows, Out-of-Core > 5x 512MB InnoDB Buffer Pool) MySQL 8.0 Benchmark:
 * Phase A1: 10,000,000 rows in monolithic ledger_entry (Mega-Advertiser #1 owns 2,500,000 rows; 999 advertisers own 7,500,000 rows)
 *           -> Measures physical .ibd data+index GiB, EXPLAIN plans, OFFSET 2,000,000 vs FORCE INDEX Cursor Seek latency!
 *           -> Truncates monolithic table immediately after archiving metrics to free disk space.
 * Phase A2: 10,000,000 rows routed via 64-bit Genetic Snowflake ID across 4 physical shards (ledger_entry_0 .. ledger_entry_3)
 *           -> Measures 32-thread 4-Shard Scatter-Gather (UNION ALL) vs Genetic O(1) Single-Shard Point Lookup & Cursor QPS/P99!
 *           -> Truncates sharded tables after archiving metrics.
 */
public class Scale10MDeepPaginationAndShardingBench {

    private static final String JDBC_URL =
            "jdbc:mysql://127.0.0.1:13306/ad_ledger?useUnicode=true&characterEncoding=utf8"
            + "&serverTimezone=Asia/Shanghai&rewriteBatchedStatements=true&allowPublicKeyRetrieval=true&useSSL=false";
    private static final long EPOCH_2026_MS = 1767225600000L;
    private static final long GENE_MASK = 0x3FL;

    private static final int TOTAL_ROWS = 10_000_000;
    private static final int BATCH_SIZE = 5_000;
    private static final int LOADER_THREADS = 12;
    private static final long HOT_ADV_ID = 10_001L; // shard = 10001 & 3 = 1; owns 25% = 2,500,000 rows!

    public static void main(String[] args) throws Exception {
        DriverManager.getDriver(JDBC_URL);

        System.out.println("=== Phase A1: Populating 10,000,000 real ledger_entry rows (Out-of-Core > 512MB Buffer Pool) ===");
        cleanTables();

        long tLoadStart = System.currentTimeMillis();
        AtomicLong globalSeq = new AtomicLong(1L);
        AtomicLong[] advSeqs = new AtomicLong[1001];
        for (int i = 0; i <= 1000; i++) {
            advSeqs[i] = new AtomicLong(0L);
        }
        List<String> sampledGeneticEntryNos = Collections.synchronizedList(new ArrayList<>(4096));

        populateRows(false, advSeqs, globalSeq, sampledGeneticEntryNos);
        double loadMonolithicSec = (System.currentTimeMillis() - tLoadStart) / 1000.0;

        long exactCount;
        long dataBytes;
        long indexBytes;
        long hotAdvCount;
        long cursorAt2MDepth;

        try (Connection conn = openConn()) {
            try (Statement st = conn.createStatement()) {
                st.execute("ANALYZE TABLE ledger_entry");
            }
            exactCount = queryLong(conn, "SELECT COUNT(*) FROM ledger_entry");
            hotAdvCount = queryLong(conn, "SELECT COUNT(*) FROM ledger_entry WHERE advertiser_id = " + HOT_ADV_ID);
            long[] sizes = queryTableBytes(conn, "ledger_entry");
            dataBytes = sizes[0];
            indexBytes = sizes[1];
            // Find the exact id at depth 2,000,000 from newest for HOT_ADV_ID (which has 2,500,000 rows!)
            long minHotId = queryLong(conn, "SELECT MIN(id) FROM ledger_entry FORCE INDEX (idx_adv_cursor) WHERE advertiser_id = " + HOT_ADV_ID);
            long maxHotId = queryLong(conn, "SELECT MAX(id) FROM ledger_entry FORCE INDEX (idx_adv_cursor) WHERE advertiser_id = " + HOT_ADV_ID);
            // Hot advertiser gets every 4th row uniformly, so 2,000,000 rows down from maxHotId is ~20% from minHotId
            cursorAt2MDepth = minHotId + (maxHotId - minHotId) / 5;
        }

        double totalGiB = (dataBytes + indexBytes) / (1024.0 * 1024.0 * 1024.0);
        System.out.printf("Loaded %,d rows (Hot Advertiser %,d rows) in %.1fs (%,.0f rows/s) | Physical Size: %.2f GiB (Data %.2f GiB + Index %.2f GiB)%n",
                exactCount, hotAdvCount, loadMonolithicSec, exactCount / loadMonolithicSec,
                totalGiB, dataBytes / 1073741824.0, indexBytes / 1073741824.0);

        String explainOffset2M;
        String explainCursor2M;
        double offset2MAvgMs;
        double cursor2MAvgMs;

        try (Connection conn = openConn()) {
            explainOffset2M = explainToString(conn,
                    "EXPLAIN SELECT * FROM ledger_entry WHERE advertiser_id = " + HOT_ADV_ID + " ORDER BY id DESC LIMIT 2000000, 50");
            explainCursor2M = explainToString(conn,
                    "EXPLAIN SELECT * FROM ledger_entry FORCE INDEX (idx_adv_cursor) WHERE advertiser_id = " + HOT_ADV_ID
                            + " AND id < " + cursorAt2MDepth + " ORDER BY id DESC LIMIT 50");

            // Measure OFFSET 2,000,000, 50 out-of-core latency (5 iterations)
            int offsetRuns = 5;
            long tOff0 = System.nanoTime();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT * FROM ledger_entry WHERE advertiser_id = ? ORDER BY id DESC LIMIT 2000000, 50")) {
                for (int r = 0; r < offsetRuns; r++) {
                    ps.setLong(1, HOT_ADV_ID);
                    int cnt = 0;
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) cnt++;
                    }
                    if (cnt != 50) throw new IllegalStateException("Expected 50 rows from OFFSET 2M, got " + cnt);
                }
            }
            offset2MAvgMs = ((System.nanoTime() - tOff0) / 1_000_000.0) / offsetRuns;

            // Measure FORCE INDEX Cursor Seek at 2,000,000-row depth (50 iterations)
            int cursorRuns = 50;
            long tCur0 = System.nanoTime();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT * FROM ledger_entry FORCE INDEX (idx_adv_cursor) WHERE advertiser_id = ? AND id < ? ORDER BY id DESC LIMIT 50")) {
                for (int r = 0; r < cursorRuns; r++) {
                    ps.setLong(1, HOT_ADV_ID);
                    ps.setLong(2, cursorAt2MDepth - r * 10L);
                    int cnt = 0;
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) cnt++;
                    }
                    if (cnt != 50) throw new IllegalStateException("Expected 50 rows from Cursor Seek, got " + cnt);
                }
            }
            cursor2MAvgMs = ((System.nanoTime() - tCur0) / 1_000_000.0) / cursorRuns;
        }

        double paginationSpeedup = offset2MAvgMs / Math.max(cursor2MAvgMs, 0.001);
        System.out.printf("10M-Row Out-of-Core Deep Pagination (Depth 2,000,000): OFFSET = %.2f ms vs Cursor Seek = %.3f ms (Speedup = %.1fx)%n",
                offset2MAvgMs, cursor2MAvgMs, paginationSpeedup);
        System.out.println("  EXPLAIN OFFSET 2M : " + explainOffset2M);
        System.out.println("  EXPLAIN CURSOR 2M : " + explainCursor2M);

        // Reclaim monolithic 3+ GiB .ibd immediately before loading 10,000,000 sharded rows!
        System.out.println("Truncating monolithic ledger_entry to reclaim ~3 GiB before Phase A2 4-Shard 10M test...");
        try (Connection conn = openConn(); Statement st = conn.createStatement()) {
            st.execute("TRUNCATE TABLE ledger_entry");
        }

        System.out.println("\n=== Phase A2: Populating 10,000,000 Genetic-Sharded rows across ledger_entry_0 .. ledger_entry_3 ===");
        for (int i = 0; i <= 1000; i++) {
            advSeqs[i].set(0L);
        }
        globalSeq.set(1L);
        sampledGeneticEntryNos.clear();

        long tShardLoad0 = System.currentTimeMillis();
        populateRows(true, advSeqs, globalSeq, sampledGeneticEntryNos);
        double loadShardedSec = (System.currentTimeMillis() - tShardLoad0) / 1000.0;

        long totalShardedRows = 0L;
        long totalShardedBytes = 0L;
        long[] perShardCounts = new long[4];
        try (Connection conn = openConn(); Statement st = conn.createStatement()) {
            for (int s = 0; s < 4; s++) {
                st.execute("ANALYZE TABLE ledger_entry_" + s);
                perShardCounts[s] = queryLong(conn, "SELECT COUNT(*) FROM ledger_entry_" + s);
                long[] sz = queryTableBytes(conn, "ledger_entry_" + s);
                totalShardedRows += perShardCounts[s];
                totalShardedBytes += (sz[0] + sz[1]);
            }
        }
        System.out.printf("Loaded %,d sharded rows [%d, %d, %d, %d] in %.1fs (%.2f GiB total)%n",
                totalShardedRows, perShardCounts[0], perShardCounts[1], perShardCounts[2], perShardCounts[3],
                loadShardedSec, totalShardedBytes / 1073741824.0);

        // Benchmark 32-thread Point Lookup by entry_no WITHOUT advertiserId:
        // Baseline: 4-Shard Scatter-Gather UNION ALL vs Genetic O(1) Single-Shard Extraction!
        int queryOps = 4000;
        double[] scatterStats = runPointLookupBench(32, queryOps, sampledGeneticEntryNos, false);
        double[] geneticStats = runPointLookupBench(32, queryOps, sampledGeneticEntryNos, true);

        System.out.printf("10M-Row 4-Shard Lookup by entry_no (32 Threads):%n"
                        + "  Scatter-Gather (4-Shard UNION ALL) : %8.1f QPS | P50 %.2f ms | P99 %.2f ms%n"
                        + "  64-bit Genetic O(1) Single-Shard   : %8.1f QPS | P50 %.2f ms | P99 %.2f ms (%.2fx QPS)%n",
                scatterStats[0], scatterStats[1], scatterStats[2],
                geneticStats[0], geneticStats[1], geneticStats[2],
                geneticStats[0] / scatterStats[0]);

        // Reclaim sharded 3+ GiB .ibd space after benchmark
        System.out.println("Truncating 10M sharded benchmark tables to restore /data free disk space...");
        cleanTables();

        String jsonReport = String.format(Locale.US,
                "{\n"
                + "  \"monolithicTotalRows\": %d,\n"
                + "  \"hotAdvertiserRows\": %d,\n"
                + "  \"innodbBufferPoolMiB\": 512,\n"
                + "  \"monolithicTablePhysicalGiB\": %.3f,\n"
                + "  \"monolithicDataBytes\": %d,\n"
                + "  \"monolithicIndexBytes\": %d,\n"
                + "  \"bulkLoadSeconds\": %.2f,\n"
                + "  \"deepPaginationDepth\": 2000000,\n"
                + "  \"pageSize\": 50,\n"
                + "  \"offset2MAvgLatencyMs\": %.3f,\n"
                + "  \"cursorSeek2MAvgLatencyMs\": %.3f,\n"
                + "  \"deepPaginationSpeedup\": %.1f,\n"
                + "  \"explainOffset2M\": \"%s\",\n"
                + "  \"explainCursor2M\": \"%s\",\n"
                + "  \"shardedTotalRows\": %d,\n"
                + "  \"perShardRowCounts\": [%d, %d, %d, %d],\n"
                + "  \"shardedPhysicalGiB\": %.3f,\n"
                + "  \"scatterGather4ShardUnionQps\": %.1f,\n"
                + "  \"scatterGatherP50Ms\": %.3f,\n"
                + "  \"scatterGatherP99Ms\": %.3f,\n"
                + "  \"geneticSingleShardO1Qps\": %.1f,\n"
                + "  \"geneticSingleShardP50Ms\": %.3f,\n"
                + "  \"geneticSingleShardP99Ms\": %.3f,\n"
                + "  \"geneticRoutingQpsSpeedup\": %.2f\n"
                + "}\n",
                exactCount, hotAdvCount, totalGiB, dataBytes, indexBytes, loadMonolithicSec,
                offset2MAvgMs, cursor2MAvgMs, paginationSpeedup,
                explainOffset2M.replace("\"", "'"), explainCursor2M.replace("\"", "'"),
                totalShardedRows, perShardCounts[0], perShardCounts[1], perShardCounts[2], perShardCounts[3],
                totalShardedBytes / 1073741824.0,
                scatterStats[0], scatterStats[1], scatterStats[2],
                geneticStats[0], geneticStats[1], geneticStats[2],
                geneticStats[0] / scatterStats[0]
        );

        Path reportPath = Path.of("target/benchmarks/scale_10m_out_of_core_benchmark.json");
        Files.createDirectories(reportPath.getParent());
        Files.writeString(reportPath, jsonReport);
        System.out.println("\nSaved verified 10M-row report to " + reportPath);
    }

    private static void populateRows(boolean sharded, AtomicLong[] advSeqs, AtomicLong globalSeq,
                                     List<String> sampledIds) throws Exception {
        int totalBatches = TOTAL_ROWS / BATCH_SIZE;
        AtomicInteger batchCounter = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(LOADER_THREADS);
        List<Future<?>> futures = new ArrayList<>();
        long baseTs = System.currentTimeMillis() - EPOCH_2026_MS;

        for (int t = 0; t < LOADER_THREADS; t++) {
            final int workerId = t;
            futures.add(pool.submit(() -> {
                try (Connection conn = openConn()) {
                    conn.setAutoCommit(false);
                    PreparedStatement monoPs = null;
                    PreparedStatement[] shardPs = new PreparedStatement[4];
                    if (!sharded) {
                        monoPs = conn.prepareStatement(
                                "INSERT INTO ledger_entry (entry_no, advertiser_id, sub_account_id, account_type, "
                                + "biz_type, ref_id, direction, amount_micros, before_micros, after_micros, seq_no, remark) "
                                + "VALUES (?, ?, ?, 'CASH', 'AD_DEDUCT', ?, 'DEBIT', 100000, 500000000, 499900000, ?, '10M scale')");
                    } else {
                        for (int s = 0; s < 4; s++) {
                            shardPs[s] = conn.prepareStatement(
                                    "INSERT INTO ledger_entry_" + s + " (entry_no, advertiser_id, sub_account_id, account_type, "
                                    + "biz_type, ref_id, direction, amount_micros, before_micros, after_micros, seq_no, remark) "
                                    + "VALUES (?, ?, ?, 'CASH', 'AD_DEDUCT', ?, 'DEBIT', 100000, 500000000, 499900000, ?, '10M sharded')");
                        }
                    }

                    while (true) {
                        int b = batchCounter.getAndIncrement();
                        if (b >= totalBatches) break;

                        int[] shardBatchCounts = new int[4];
                        for (int i = 0; i < BATCH_SIZE; i++) {
                            long g = globalSeq.getAndIncrement();
                            // 25% of all 10M rows belong to HOT_ADV_ID (2.5M rows!), remaining 75% across 1000 advertisers
                            int slot;
                            long advId;
                            if ((g & 3L) == 0L) {
                                slot = 0;
                                advId = HOT_ADV_ID;
                            } else {
                                slot = 1 + (int) (g % 999L);
                                advId = 10_001L + slot;
                            }
                            long seq = advSeqs[slot].incrementAndGet();
                            long gene = advId & GENE_MASK;
                            long geneticId = ((baseTs + (g >> 12)) << 22)
                                    | ((long) (workerId & 0xF) << 18)
                                    | ((g & 0xFFFL) << 6)
                                    | gene;
                            String entryNo = String.format("GLE-%016x", geneticId);
                            if (i == 0 && sampledIds.size() < 4096) {
                                sampledIds.add(entryNo);
                            }

                            PreparedStatement targetPs;
                            if (!sharded) {
                                targetPs = monoPs;
                            } else {
                                int shard = (int) (gene & 3L);
                                targetPs = shardPs[shard];
                                shardBatchCounts[shard]++;
                            }
                            targetPs.setString(1, entryNo);
                            targetPs.setLong(2, advId);
                            targetPs.setLong(3, advId);
                            targetPs.setString(4, entryNo);
                            targetPs.setLong(5, seq);
                            targetPs.addBatch();
                        }

                        if (!sharded) {
                            monoPs.executeBatch();
                        } else {
                            for (int s = 0; s < 4; s++) {
                                if (shardBatchCounts[s] > 0) {
                                    shardPs[s].executeBatch();
                                }
                            }
                        }
                        conn.commit();

                        if ((b + 1) % 400 == 0) {
                            System.out.printf("  Progress: %,d / %,d rows committed...%n", (b + 1) * BATCH_SIZE, TOTAL_ROWS);
                        }
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }

        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();
    }

    private static double[] runPointLookupBench(int threads, int totalQueries,
                                                List<String> sampledEntryNos, boolean useGeneticRoute) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        long[] latNanos = new long[totalQueries];
        AtomicInteger idx = new AtomicInteger(0);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);

        String unionSql = "SELECT id, advertiser_id, amount_micros FROM ledger_entry_0 WHERE entry_no = ? "
                + "UNION ALL SELECT id, advertiser_id, amount_micros FROM ledger_entry_1 WHERE entry_no = ? "
                + "UNION ALL SELECT id, advertiser_id, amount_micros FROM ledger_entry_2 WHERE entry_no = ? "
                + "UNION ALL SELECT id, advertiser_id, amount_micros FROM ledger_entry_3 WHERE entry_no = ?";

        long t0 = System.nanoTime();
        for (int w = 0; w < threads; w++) {
            futures.add(pool.submit(() -> {
                try (Connection conn = openConn()) {
                    PreparedStatement unionPs = useGeneticRoute ? null : conn.prepareStatement(unionSql);
                    PreparedStatement[] singlePs = new PreparedStatement[4];
                    if (useGeneticRoute) {
                        for (int s = 0; s < 4; s++) {
                            singlePs[s] = conn.prepareStatement(
                                    "SELECT id, advertiser_id, amount_micros FROM ledger_entry_" + s + " WHERE entry_no = ?");
                        }
                    }
                    gate.await();
                    while (true) {
                        int i = idx.getAndIncrement();
                        if (i >= totalQueries) break;
                        String targetNo = sampledEntryNos.get(i % sampledEntryNos.size());
                        long s0 = System.nanoTime();
                        if (!useGeneticRoute) {
                            unionPs.setString(1, targetNo);
                            unionPs.setString(2, targetNo);
                            unionPs.setString(3, targetNo);
                            unionPs.setString(4, targetNo);
                            try (ResultSet rs = unionPs.executeQuery()) {
                                if (!rs.next()) throw new IllegalStateException("Missing " + targetNo);
                            }
                        } else {
                            long id = Long.parseUnsignedLong(targetNo.substring(4), 16);
                            int shard = (int) ((id & GENE_MASK) & 3L);
                            PreparedStatement ps = singlePs[shard];
                            ps.setString(1, targetNo);
                            try (ResultSet rs = ps.executeQuery()) {
                                if (!rs.next()) throw new IllegalStateException("Missing " + targetNo + " on shard " + shard);
                            }
                        }
                        latNanos[i] = System.nanoTime() - s0;
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }
        gate.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        long elapsed = System.nanoTime() - t0;
        pool.shutdown();

        Arrays.sort(latNanos);
        double qps = totalQueries / (elapsed / 1_000_000_000.0);
        double p50 = latNanos[(int) (totalQueries * 0.50)] / 1_000_000.0;
        double p99 = latNanos[(int) (totalQueries * 0.99)] / 1_000_000.0;
        return new double[]{qps, p50, p99};
    }

    private static void cleanTables() throws Exception {
        try (Connection conn = openConn(); Statement st = conn.createStatement()) {
            st.execute("SET FOREIGN_KEY_CHECKS=0");
            for (String tbl : new String[]{
                    "advertiser", "sub_account", "sub_account_bucket", "grant_lot",
                    "ad_campaign", "billing_event", "ledger_entry",
                    "outbox_event", "daily_statement", "recon_diff"
            }) {
                st.execute("TRUNCATE TABLE " + tbl);
            }
            for (int s = 0; s < 4; s++) {
                st.execute("TRUNCATE TABLE ledger_entry_" + s);
                st.execute("TRUNCATE TABLE billing_event_" + s);
            }
            st.execute("INSERT IGNORE INTO sub_account (advertiser_id, account_type, available_micros, frozen_micros, last_seq_no, version) " +
                    "VALUES (0, 'PLATFORM_REVENUE', 0, 0, 0, 0), (0, 'PLATFORM_COMPENSATION', 0, 0, 0, 0)");
            st.execute("SET FOREIGN_KEY_CHECKS=1");
        }
    }

    private static Connection openConn() throws SQLException {
        return DriverManager.getConnection(JDBC_URL, "root", System.getenv("MYSQL_ROOT_PASSWORD"));
    }

    private static long queryLong(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static long[] queryTableBytes(Connection conn, String tableName) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'ad_ledger' AND TABLE_NAME = ?")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new long[]{rs.getLong(1), rs.getLong(2)};
            }
        }
    }

    private static String explainToString(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return String.format("type=%s, key=%s, key_len=%s, rows=%s, filtered=%s, Extra=%s",
                    rs.getString("type"), rs.getString("key"), rs.getString("key_len"),
                    rs.getString("rows"), rs.getString("filtered"), rs.getString("Extra"));
        }
    }
}
