import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Production-Scale Steady-State Benchmark Driver:
 * - 1,000 Active Advertisers & 1,000 Active Campaigns (Dual-Ledger 40% GRANT + 60% CASH so split-deduction triggers at scale)
 * - Pareto / Zipf 80-20 Hotspot Traffic Skew:
 *     * Top 2% KA Advertisers (20 accounts)    -> 50% of traffic (250,000 events)
 *     * Mid 18% Advertisers   (180 accounts)   -> 30% of traffic (150,000 events)
 *     * Tail 80% Advertisers  (800 accounts)   -> 20% of traffic (100,000 events)
 * - 10,000 JIT warmup requests + 500,000 measured continuous HTTP/1.1 requests (64 concurrent threads)
 * - Zero-allocation primitive long[] latency recording + full Kafka micro-batch drain + 1,000-advertiser 3-way reconciliation audit.
 */
public class Scale500kZipfSteadyStateBench {

    private static final int NUM_ADVERTISERS = 1_000;
    private static final long CLICK_COST_MICROS = 100_000L; // 0.10 CNY

    public static void main(String[] args) {
        try {
            runMain(args);
            System.exit(0);
        } catch (Throwable t) {
            t.printStackTrace();
            System.exit(1);
        }
    }

    private static void runMain(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://127.0.0.1:18080";
        int concurrency = args.length > 1 ? Integer.parseInt(args[1]) : 64;
        int warmupReqs = args.length > 2 ? Integer.parseInt(args[2]) : 10_000;
        int measureReqs = args.length > 3 ? Integer.parseInt(args[3]) : 500_000;

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(Executors.newFixedThreadPool(concurrency + 16))
                .build();

        String runId = "Z500K-" + UUID.randomUUID().toString().substring(0, 6);
        System.out.printf("=== Provisioning %,d Advertisers & %,d Active Campaigns (Run %s) ===%n",
                NUM_ADVERTISERS, NUM_ADVERTISERS, runId);

        long tSetup0 = System.currentTimeMillis();
        long[] advIds = new long[NUM_ADVERTISERS];
        long[] campIds = new long[NUM_ADVERTISERS];

        ExecutorService setupPool = Executors.newFixedThreadPool(32);
        List<Future<?>> setupFutures = new ArrayList<>(NUM_ADVERTISERS);
        for (int idx = 0; idx < NUM_ADVERTISERS; idx++) {
            final int i = idx;
            setupFutures.add(setupPool.submit(() -> {
                // Size budgets safely above expected Zipf clicks while guaranteeing GRANT -> CASH cross-over:
                // Top 20 get ~12,750 clicks -> fund 22,000 clicks (35% GRANT = 7,700 clicks, 65% CASH = 14,300 clicks)
                // Mid 180 get ~850 clicks   -> fund 2,500 clicks  (30% GRANT = 750 clicks,   70% CASH = 1,750 clicks)
                // Tail 800 get ~128 clicks  -> fund 600 clicks    (20% GRANT = 120 clicks,   80% CASH = 480 clicks)
                long budgetClicks;
                long grantClicks;
                if (i < 20) {
                    budgetClicks = 22_000L;
                    grantClicks = 7_700L;
                } else if (i < 200) {
                    budgetClicks = 2_500L;
                    grantClicks = 750L;
                } else {
                    budgetClicks = 600L;
                    grantClicks = 120L;
                }
                long totalBudget = budgetClicks * CLICK_COST_MICROS;
                long grantAmt = grantClicks * CLICK_COST_MICROS;
                long cashAmt = totalBudget - grantAmt;

                String advJson = postJson(client, baseUrl + "/api/v1/advertisers",
                        "{\"name\":\"Adv-" + runId + "-" + i + "\",\"dailyBudgetMicros\":" + totalBudget + "}", 15);
                long advId = extractJsonLong(advJson, "id");

                postJson(client, baseUrl + "/api/v1/advertisers/" + advId + "/fund",
                        "{\"accountType\":\"GRANT\",\"orderNo\":\"G-" + runId + "-" + i + "\",\"amountMicros\":" + grantAmt + "}", 15);
                postJson(client, baseUrl + "/api/v1/advertisers/" + advId + "/fund",
                        "{\"accountType\":\"CASH\",\"orderNo\":\"C-" + runId + "-" + i + "\",\"amountMicros\":" + cashAmt + "}", 15);

                String campJson = postJson(client, baseUrl + "/api/v1/campaigns",
                        "{\"advertiserId\":" + advId + ",\"name\":\"Camp-" + runId + "-" + i
                                + "\",\"bidType\":\"CPC\",\"bidPriceMicros\":" + CLICK_COST_MICROS
                                + ",\"dailyBudgetMicros\":" + totalBudget + ",\"activate\":true}", 15);
                long campId = extractJsonLong(campJson, "id");
                advIds[i] = advId;
                campIds[i] = campId;
                return null;
            }));
        }
        for (Future<?> f : setupFutures) {
            f.get(180, TimeUnit.SECONDS);
        }
        setupPool.shutdown();
        double setupSec = (System.currentTimeMillis() - tSetup0) / 1000.0;
        System.out.printf("Provisioned %,d advertisers & campaigns (%,d sub-accounts) in %.2fs%n",
                NUM_ADVERTISERS, NUM_ADVERTISERS * 3, setupSec);

        // Record baseline settledEvents before warmup
        String preMetrics = getJson(client, baseUrl + "/api/v1/metrics/summary", 10);
        long baseSettled = extractJsonLong(preMetrics, "settledEvents");
        long baseFlushes = extractJsonLong(preMetrics, "dbTxFlushes");

        // 1. Warmup Phase (10,000 Zipf requests)
        System.out.printf("=== Running Warmup Phase (%,d requests, %d threads) ===%n", warmupReqs, concurrency);
        PhaseResult warmRes = runZipfPhase(client, baseUrl, campIds, concurrency, warmupReqs, runId + "-W");
        System.out.printf("Warmup complete: %.1f QPS | accepted=%,d | errors=%d%n",
                warmRes.qps, warmRes.accepted, warmRes.errors);

        // 2. Measured Steady-State Phase (500,000 Zipf requests!)
        System.out.printf("=== Running Measured 500k Zipf 80/20 Steady-State Phase (%,d requests, %d threads) ===%n",
                measureReqs, concurrency);
        PhaseResult res = runZipfPhase(client, baseUrl, campIds, concurrency, measureReqs, runId + "-M");
        System.out.printf("HTTP Ingress Complete in %.2fs: %.1f QPS | accepted=%,d | errors=%d | P50=%.2fms | P95=%.2fms | P99=%.2fms | P99.9=%.2fms%n",
                res.durationSec, res.qps, res.accepted, res.errors, res.p50Ms, res.p95Ms, res.p99Ms, res.p999Ms);

        // 3. Wait for Kafka 8-partition micro-batch consumers to finish draining all accepted events to MySQL
        long targetSettled = baseSettled + warmRes.accepted + res.accepted;
        long tDrain0 = System.currentTimeMillis();
        long drainDeadline = tDrain0 + 180_000L;
        long curSettled = 0L;
        while (System.currentTimeMillis() < drainDeadline) {
            String mJson = getJson(client, baseUrl + "/api/v1/metrics/summary", 10);
            curSettled = extractJsonLong(mJson, "settledEvents");
            if (curSettled >= targetSettled) {
                break;
            }
            Thread.sleep(200L);
        }
        double postIngressDrainSec = (System.currentTimeMillis() - tDrain0) / 1000.0;
        String finalMetrics = getJson(client, baseUrl + "/api/v1/metrics/summary", 10);
        long deltaSettled = extractJsonLong(finalMetrics, "settledEvents") - baseSettled;
        long deltaFlushes = extractJsonLong(finalMetrics, "dbTxFlushes") - baseFlushes;
        double compressionRatio = deltaFlushes > 0 ? (double) deltaSettled / deltaFlushes : 0.0;
        double e2eSettlementTps = deltaSettled / ((warmRes.durationSec + res.durationSec) + postIngressDrainSec);

        System.out.printf("Kafka -> MySQL Micro-Batch Drain Complete (+%.2fs tail drain): settled=%,d events in %,d MySQL tx (%.2fx compression, %.1f events/s E2E)%n",
                postIngressDrainSec, deltaSettled, deltaFlushes, compressionRatio, e2eSettlementTps);

        // 4. Run full 1,000-Advertiser Parallel 3-Way Reconciliation (MySQL SubAccount + 1M+ LedgerEntries + 510k BillingEvents + 2k Redis Keys)
        System.out.println("=== Running 1,000-Advertiser Parallel 3-Way Reconciliation & T+1 Statement Aggregation ===");
        long tRecon0 = System.currentTimeMillis();
        String reconJson = postJson(client, baseUrl + "/api/v1/reconciliation/run?autoRepair=false", "", 180);
        double reconSec = (System.currentTimeMillis() - tRecon0) / 1000.0;
        long advertisersChecked = extractJsonLong(reconJson, "advertisersChecked");
        long reconDiffs = extractJsonLong(reconJson, "discrepanciesFound");
        long statementsGenerated = extractJsonLong(reconJson, "statementsGenerated");

        System.out.printf("3-Way Reconciliation Complete in %.2fs: advertisersChecked=%,d | statementsGenerated=%,d | discrepanciesFound=%d%n",
                reconSec, advertisersChecked, statementsGenerated, reconDiffs);

        long leaseLocalHits = extractJsonLong(finalMetrics, "leaseLocalHits");
        long leaseAcquires = extractJsonLong(finalMetrics, "leaseAcquires");
        long centralLuaHits = extractJsonLong(finalMetrics, "centralLuaHits");

        String outJson = String.format(Locale.US,
                "RESULT_JSON={\"advertisers\":%d,\"campaigns\":%d,\"concurrency\":%d,"
                        + "\"warmupRequests\":%d,\"measuredRequests\":%d,\"accepted\":%d,\"errors\":%d,"
                        + "\"durationSec\":%.3f,\"qps\":%.2f,"
                        + "\"p50Ms\":%.3f,\"p95Ms\":%.3f,\"p99Ms\":%.3f,\"p999Ms\":%.3f,\"maxMs\":%.3f,"
                        + "\"top2PctTrafficShare\":0.50,\"mid18PctTrafficShare\":0.30,\"tail80PctTrafficShare\":0.20,"
                        + "\"totalSettledEvents\":%d,\"mysqlBatchTransactions\":%d,\"txCompressionRatio\":%.2f,"
                        + "\"postIngressKafkaDrainSec\":%.3f,\"e2eMysqlSettlementEventsPerSec\":%.2f,"
                        + "\"leaseLocalHits\":%d,\"leaseAcquires\":%d,\"centralLuaHits\":%d,"
                        + "\"reconciliationAdvertisersChecked\":%d,\"dailyStatementsGenerated\":%d,"
                        + "\"reconciliationDurationSec\":%.3f,\"reconDiffs\":%d}",
                NUM_ADVERTISERS, NUM_ADVERTISERS, concurrency,
                warmupReqs, measureReqs, res.accepted, res.errors,
                res.durationSec, res.qps,
                res.p50Ms, res.p95Ms, res.p99Ms, res.p999Ms, res.maxMs,
                deltaSettled, deltaFlushes, compressionRatio,
                postIngressDrainSec, e2eSettlementTps,
                leaseLocalHits, leaseAcquires, centralLuaHits,
                advertisersChecked, statementsGenerated,
                reconSec, reconDiffs);
        System.out.println(outJson);
        System.exit(0);
    }

    record PhaseResult(int accepted, int errors, double durationSec, double qps,
                       double p50Ms, double p95Ms, double p99Ms, double p999Ms, double maxMs) {}

    /**
     * Deterministic Zipf / Pareto 80-20 selector:
     * - 50% of requests -> Top 20 KA advertisers (0..19)
     * - 30% of requests -> Mid 180 advertisers   (20..199)
     * - 20% of requests -> Tail 800 advertisers  (200..999)
     */
    private static int selectZipfAdvertiserIndex(int seq) {
        int bucket = seq % 10;
        int mix = Integer.remainderUnsigned(seq * 0x9E3779B9, 100_000);
        if (bucket < 5) {
            // 50% traffic -> Top 2% (20 KA advertisers)
            return mix % 20;
        } else if (bucket < 8) {
            // 30% traffic -> Mid 18% (180 advertisers)
            return 20 + (mix % 180);
        } else {
            // 20% traffic -> Long-Tail 80% (800 advertisers)
            return 200 + (mix % 800);
        }
    }

    private static PhaseResult runZipfPhase(HttpClient client, String baseUrl, long[] campIds,
                                            int concurrency, int totalReqs, String prefix) throws Exception {
        URI uri = URI.create(baseUrl + "/api/v1/billing/events");
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        long[] latNanos = new long[totalReqs];
        AtomicInteger seq = new AtomicInteger(0);
        AtomicInteger accepted = new AtomicInteger(0);
        AtomicInteger errors = new AtomicInteger(0);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(concurrency);

        long t0 = System.nanoTime();
        for (int w = 0; w < concurrency; w++) {
            futures.add(pool.submit(() -> {
                try {
                    gate.await();
                    while (true) {
                        int i = seq.getAndIncrement();
                        if (i >= totalReqs) break;
                        int advIdx = selectZipfAdvertiserIndex(i);
                        long campId = campIds[advIdx];
                        String body = "{\"eventId\":\"" + prefix + "-" + i + "\",\"campaignId\":" + campId
                                + ",\"eventType\":\"CLICK\",\"costMicros\":" + CLICK_COST_MICROS
                                + ",\"mode\":\"V3_LEASE_MICROBATCH\"}";
                        HttpRequest req = HttpRequest.newBuilder(uri)
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(body))
                                .timeout(Duration.ofSeconds(15))
                                .build();
                        long s = System.nanoTime();
                        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                        latNanos[i] = System.nanoTime() - s;
                        if (resp.statusCode() == 200 && resp.body().contains("\"accepted\":true")) {
                            accepted.incrementAndGet();
                        } else {
                            errors.incrementAndGet();
                        }
                        if (i > 0 && i % 100_000 == 0) {
                            double elapsed = (System.nanoTime() - t0) / 1_000_000_000.0;
                            System.out.printf("  Progress: %,d / %,d requests (%.1f QPS)...%n", i, totalReqs, i / elapsed);
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                }
            }));
        }
        gate.countDown();
        for (Future<?> f : futures) {
            f.get(600, TimeUnit.SECONDS);
        }
        double durationSec = (System.nanoTime() - t0) / 1_000_000_000.0;
        pool.shutdown();

        Arrays.sort(latNanos);
        return new PhaseResult(
                accepted.get(),
                errors.get(),
                durationSec,
                totalReqs / durationSec,
                pct(latNanos, 0.50),
                pct(latNanos, 0.95),
                pct(latNanos, 0.99),
                pct(latNanos, 0.999),
                pct(latNanos, 1.00)
        );
    }

    private static double pct(long[] sortedNanos, double p) {
        if (sortedNanos.length == 0) return 0.0;
        int idx = Math.min(sortedNanos.length - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.length) - 1));
        return sortedNanos[idx] / 1_000_000.0;
    }

    private static String getJson(HttpClient client, String url, int timeoutSec) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .GET()
                .timeout(Duration.ofSeconds(timeoutSec))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("HTTP " + resp.statusCode() + " from GET " + url + ": " + resp.body());
        }
        return resp.body();
    }

    private static String postJson(HttpClient client, String url, String json, int timeoutSec) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .timeout(Duration.ofSeconds(timeoutSec))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("HTTP " + resp.statusCode() + " from POST " + url + ": " + resp.body());
        }
        return resp.body();
    }

    private static long extractJsonLong(String json, String key) {
        String pattern = "\"" + key + "\":";
        int pos = json.indexOf(pattern);
        if (pos < 0) throw new IllegalStateException("Key " + key + " not found in " + json);
        int start = pos + pattern.length();
        while (start < json.length() && !Character.isDigit(json.charAt(start)) && json.charAt(start) != '-') start++;
        int end = start;
        while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) end++;
        return Long.parseLong(json.substring(start, end));
    }
}
