import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-JVM Load-Balanced Chaos Traffic Driver:
 * - Round-robins high-concurrency billing requests across multiple live Spring Boot JVM endpoints (e.g. :18081 & :18082)
 * - Performs automatic upstream failover (just like Envoy/Nginx) when a target JVM is frozen by `kill -SIGSTOP` or killed via `kill -9`!
 * - Outputs machine-parseable JSON metrics (throughput, failover count, accepted events, P50/P99 latency).
 */
public class MultiNodeChaosDriver {

    public static void main(String[] args) throws Exception {
        String[] endpoints = args[0].split(",");
        String[] campIdStrs = args[1].split(",");
        long[] campIds = new long[campIdStrs.length];
        for (int i = 0; i < campIdStrs.length; i++) {
            campIds[i] = Long.parseLong(campIdStrs[i].trim());
        }
        int concurrency = Integer.parseInt(args[2]);
        int totalRequests = Integer.parseInt(args[3]);
        long costMicros = Long.parseLong(args[4]);

        ExecutorService httpPool = Executors.newFixedThreadPool(concurrency + 8);
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(600))
                .executor(httpPool)
                .build();

        String runPrefix = "CHAOS-" + UUID.randomUUID().toString().substring(0, 8) + "-";
        AtomicInteger cursor = new AtomicInteger(0);
        AtomicInteger acceptedCount = new AtomicInteger(0);
        AtomicInteger rejectedBudgetCount = new AtomicInteger(0);
        AtomicInteger failoverSuccessCount = new AtomicInteger(0);
        AtomicInteger hardErrorCount = new AtomicInteger(0);
        long[] latenciesNs = new long[totalRequests];

        ExecutorService workers = Executors.newFixedThreadPool(concurrency);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(concurrency);

        long tStart = System.nanoTime();
        for (int w = 0; w < concurrency; w++) {
            futures.add(workers.submit(() -> {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                while (true) {
                    int idx = cursor.getAndIncrement();
                    if (idx >= totalRequests) {
                        break;
                    }
                    long campId = campIds[idx % campIds.length];
                    String eventId = runPrefix + idx;
                    String body = "{\"eventId\":\"" + eventId + "\",\"campaignId\":" + campId
                            + ",\"eventType\":\"CLICK\",\"costMicros\":" + costMicros
                            + ",\"mode\":\"V3_LEASE_MICROBATCH\"}";

                    long reqT0 = System.nanoTime();
                    int primaryIdx = idx % endpoints.length;
                    boolean handled = false;

                    for (int attempt = 0; attempt < endpoints.length; attempt++) {
                        String base = endpoints[(primaryIdx + attempt) % endpoints.length];
                        try {
                            HttpRequest req = HttpRequest.newBuilder(URI.create(base + "/api/v1/billing/events"))
                                    .header("Content-Type", "application/json")
                                    .timeout(Duration.ofMillis(900))
                                    .POST(HttpRequest.BodyPublishers.ofString(body))
                                    .build();
                            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                            if (resp.statusCode() == 200) {
                                if (attempt > 0) {
                                    failoverSuccessCount.incrementAndGet();
                                }
                                if (resp.body().contains("\"accepted\":true")) {
                                    acceptedCount.incrementAndGet();
                                } else {
                                    rejectedBudgetCount.incrementAndGet();
                                }
                                handled = true;
                                break;
                            }
                        } catch (Exception timeoutOrKilled) {
                            // Upstream frozen (SIGSTOP) or crashed (SIGKILL) -> immediately fail over to peer JVM!
                        }
                    }
                    latenciesNs[idx] = System.nanoTime() - reqT0;
                    if (!handled) {
                        hardErrorCount.incrementAndGet();
                    }
                }
            }));
        }

        gate.countDown();
        for (Future<?> f : futures) {
            f.get(180, TimeUnit.SECONDS);
        }
        long elapsedNs = System.nanoTime() - tStart;
        workers.shutdownNow();
        httpPool.shutdownNow();

        Arrays.sort(latenciesNs);
        double qps = totalRequests / (elapsedNs / 1_000_000_000.0);
        double p50Ms = latenciesNs[(int) (totalRequests * 0.50)] / 1_000_000.0;
        double p95Ms = latenciesNs[(int) (totalRequests * 0.95)] / 1_000_000.0;
        double p99Ms = latenciesNs[(int) (totalRequests * 0.99)] / 1_000_000.0;

        System.out.printf(
                "CHAOS_RESULT_JSON={\"totalRequests\":%d,\"accepted\":%d,\"rejectedBudget\":%d,\"failoverSaves\":%d,\"hardErrors\":%d,\"qps\":%.2f,\"p50Ms\":%.3f,\"p95Ms\":%.3f,\"p99Ms\":%.3f}%n",
                totalRequests, acceptedCount.get(), rejectedBudgetCount.get(),
                failoverSuccessCount.get(), hardErrorCount.get(), qps, p50Ms, p95Ms, p99Ms
        );
        System.exit(0);
    }
}
