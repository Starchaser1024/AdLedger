import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Zero-dependency JDK 21 multi-threaded HTTP/1.1 keep-alive load driver for standalone JVM GC & FlameGraph profiling.
 * Usage: java benchmarks/JvmLoadDriver.java <baseUrl> <concurrency> <warmupReqs> <measureReqs> <armTag>
 */
public class JvmLoadDriver {

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://127.0.0.1:18080";
        int concurrency = args.length > 1 ? Integer.parseInt(args[1]) : 64;
        int warmupReqs = args.length > 2 ? Integer.parseInt(args[2]) : 3000;
        int measureReqs = args.length > 3 ? Integer.parseInt(args[3]) : 24000;
        String armTag = args.length > 4 ? args[4] : "ARM";

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .executor(Executors.newFixedThreadPool(concurrency + 16))
                .build();

        long clickCost = 100_000L; // 0.10 CNY
        long totalClicks = warmupReqs + measureReqs + 5000L;
        long totalBudget = totalClicks * clickCost;

        // 0. Heal any historical test drift from prior runs before starting this arm
        postJson(client, baseUrl + "/api/v1/reconciliation/run?autoRepair=true", "");

        // 1. Setup advertiser, dual-ledger funds (40% GRANT + 60% CASH), and 4 active campaigns
        String uid = armTag + "-" + UUID.randomUUID().toString().substring(0, 6);
        String advResp = postJson(client, baseUrl + "/api/v1/advertisers",
                "{\"name\":\"GCBench-" + uid + "\",\"dailyBudgetMicros\":" + totalBudget + "}");
        long advId = extractJsonLong(advResp, "id");

        postJson(client, baseUrl + "/api/v1/advertisers/" + advId + "/fund",
                "{\"accountType\":\"GRANT\",\"orderNo\":\"G-" + uid + "\",\"amountMicros\":" + (totalBudget * 2 / 5) + "}");
        postJson(client, baseUrl + "/api/v1/advertisers/" + advId + "/fund",
                "{\"accountType\":\"CASH\",\"orderNo\":\"C-" + uid + "\",\"amountMicros\":" + (totalBudget * 3 / 5) + "}");

        long[] campIds = new long[4];
        for (int c = 0; c < 4; c++) {
            String campResp = postJson(client, baseUrl + "/api/v1/campaigns",
                    "{\"advertiserId\":" + advId + ",\"name\":\"Camp-" + uid + "-" + c
                            + "\",\"bidType\":\"CPC\",\"bidPriceMicros\":" + clickCost
                            + ",\"dailyBudgetMicros\":" + (totalBudget / 2) + ",\"activate\":true}");
            campIds[c] = extractJsonLong(campResp, "id");
        }

        // 2. JIT Warmup Phase
        runPhase(client, baseUrl, campIds, clickCost, concurrency, warmupReqs, uid + "-W");

        // 3. Measured Profiling Phase
        Result res = runPhase(client, baseUrl, campIds, clickCost, concurrency, measureReqs, uid + "-M");

        // 4. Wait until async Kafka micro-batch consumer finishes draining all (warmup + measured) clicks into MySQL
        long expectedRemaining = totalBudget - (long) (warmupReqs + res.accepted) * clickCost;
        long drainDeadline = System.currentTimeMillis() + 20_000L;
        while (System.currentTimeMillis() < drainDeadline) {
            HttpRequest accReq = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/advertisers/" + advId + "/accounts"))
                    .GET().timeout(Duration.ofSeconds(5)).build();
            String accJson = client.send(accReq, HttpResponse.BodyHandlers.ofString()).body();
            // Once MySQL GRANT (exhausted to 0) + CASH available reaches expectedRemaining, drain is 100% complete!
            if (accJson.contains("\"availableMicros\":" + expectedRemaining)) {
                break;
            }
            Thread.sleep(100L);
        }
        String reconResp = postJson(client, baseUrl + "/api/v1/reconciliation/run?autoRepair=false", "");
        long reconDiffs = extractJsonLong(reconResp, "discrepanciesFound");

        System.out.printf("RESULT_JSON={\"arm\":\"%s\",\"requests\":%d,\"accepted\":%d,\"errors\":%d,"
                        + "\"qps\":%.2f,\"p50Ms\":%.3f,\"p95Ms\":%.3f,\"p99Ms\":%.3f,\"p999Ms\":%.3f,\"maxMs\":%.3f,\"reconDiffs\":%d}%n",
                armTag, measureReqs, res.accepted, res.errors,
                res.qps, res.p50Ms, res.p95Ms, res.p99Ms, res.p999Ms, res.maxMs, reconDiffs);
        System.exit(0);
    }

    record Result(int accepted, int errors, double qps, double p50Ms, double p95Ms, double p99Ms, double p999Ms, double maxMs) {}

    private static Result runPhase(HttpClient client, String baseUrl, long[] campIds, long clickCost,
                                   int concurrency, int totalReqs, String prefix) throws Exception {
        URI uri = URI.create(baseUrl + "/api/v1/billing/events");
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        ConcurrentLinkedQueue<Long> latNanos = new ConcurrentLinkedQueue<>();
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
                        long campId = campIds[i & 3];
                        String body = "{\"eventId\":\"" + prefix + "-" + i + "\",\"campaignId\":" + campId
                                + ",\"eventType\":\"CLICK\",\"costMicros\":" + clickCost
                                + ",\"mode\":\"V3_LEASE_MICROBATCH\"}";
                        HttpRequest req = HttpRequest.newBuilder(uri)
                                .header("Content-Type", "application/json")
                                .header("X-Trace-Id", prefix + "-tr-" + i)
                                .POST(HttpRequest.BodyPublishers.ofString(body))
                                .timeout(Duration.ofSeconds(10))
                                .build();
                        long s = System.nanoTime();
                        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                        latNanos.add(System.nanoTime() - s);
                        if (resp.statusCode() == 200 && resp.body().contains("\"accepted\":true")) {
                            accepted.incrementAndGet();
                        } else {
                            errors.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                }
            }));
        }
        gate.countDown();
        for (Future<?> f : futures) {
            f.get(120, TimeUnit.SECONDS);
        }
        long elapsedNanos = System.nanoTime() - t0;
        pool.shutdown();

        List<Long> sorted = new ArrayList<>(latNanos);
        Collections.sort(sorted);
        double qps = totalReqs / (elapsedNanos / 1_000_000_000.0);
        return new Result(
                accepted.get(), errors.get(), qps,
                pct(sorted, 0.50), pct(sorted, 0.95), pct(sorted, 0.99), pct(sorted, 0.999), pct(sorted, 1.00)
        );
    }

    private static double pct(List<Long> sorted, double p) {
        if (sorted.isEmpty()) return 0.0;
        int idx = Math.min(sorted.size() - 1, Math.max(0, (int) Math.ceil(p * sorted.size()) - 1));
        return sorted.get(idx) / 1_000_000.0;
    }

    private static String postJson(HttpClient client, String url, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .timeout(Duration.ofSeconds(10))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("HTTP " + resp.statusCode() + " from " + url + ": " + resp.body());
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
