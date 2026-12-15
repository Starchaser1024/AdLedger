package com.adledger;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.billing.RealtimeBillingEngine;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.application.recon.ReconciliationAndStatementService;
import com.adledger.application.rtb.RtbTwoPhaseReservationService;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingMode;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.Advertiser;
import com.adledger.domain.entity.ReconDiff;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.outbox.OutboxRelayScheduler;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AdLedgerV2ResilienceAndTccTest {

    private static final long ONE_CNY = 1_000_000L;

    @Autowired private AccountLedgerService accountService;
    @Autowired private CampaignBudgetService campaignService;
    @Autowired private RealtimeBillingEngine billingEngine;
    @Autowired private RtbTwoPhaseReservationService rtbService;
    @Autowired private ReconciliationAndStatementService reconService;
    @Autowired private OutboxRelayScheduler outboxRelayScheduler;
    @Autowired private CampaignStatusCache statusCache;
    @Autowired private SubAccountMapper subAccountMapper;
    @Autowired private BillingEventMapper billingEventMapper;
    @Autowired private OutboxAndReconMapper reconMapper;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private AdLedgerProperties props;
    @Autowired private AdLedgerMetrics metrics;
    @Autowired private TestRestTemplate restTemplate;

    @BeforeEach
    void resetToggles() {
        billingEngine.setSimulateRedisOutage(false);
        billingEngine.setSimulateKafkaOutage(false);
        billingEngine.resetLocalBenchmarkState();
    }

    @Test
    void testDeadNodeLeaseCrashRecoveryAndGcStwFencingTokenSplitBrainDefense() throws Exception {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-LeaseCrash-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init 50 CNY");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-LeaseCrash", "CPC", 1 * ONE_CNY, 30 * ONE_CNY, true);

        CampaignStatusCache.CampaignSnapshot snap = statusCache.getCampaign(camp.getId());
        String deadNodeId = "node-dead-" + uid();

        // 1. Simulated remote node acquires a 5.00 CNY lease slice (with 250ms TTL): 1.00 CNY consumed immediately, 4.00 CNY held
        RealtimeBillingEngine.LuaDeductResult leaseRes = billingEngine.acquireRawLeaseAsNode(
                deadNodeId, "EVT-DEAD-1-" + uid(), snap, 1 * ONE_CNY, 5 * ONE_CNY, 250L, today);
        assertThat(leaseRes.code()).isEqualTo(1L);
        assertThat(leaseRes.extraLeaseMicros()).isEqualTo(4 * ONE_CNY);
        long staleEpoch = leaseRes.leaseEpoch();
        assertThat(staleEpoch).isGreaterThan(0L);

        // Settle the 1.00 CNY legitimate click before crash
        accountService.settleAsyncMicroBatchForAdvertiser(adv.getId(), List.of(
                new BillingMessagePayload("EVT-LEGIT-" + uid(), adv.getId(), camp.getId(), today,
                        "CLICK", 1 * ONE_CNY, true, deadNodeId, staleEpoch, "trace-legit")
        ));
        assertThat(getRedisBal(adv.getId())).isEqualTo(45 * ONE_CNY); // 50 - 5 leased
        assertThat(getCashAvail(adv.getId())).isEqualTo(49 * ONE_CNY); // 50 - 1 settled

        // 2. Wait 320ms so deadNodeId's lease expires without heartbeat (simulating kill -9 or long Full GC STW!)
        Thread.sleep(320L);
        long reaped = billingEngine.reapExpiredDeadNodeLeasesForDate(today);
        assertThat(reaped).isGreaterThanOrEqualTo(4 * ONE_CNY);

        // Exact 4.00 CNY un-acked quota restored to Redis online balance (45 -> 49 CNY == MySQL balance!)
        assertThat(getRedisBal(adv.getId())).isEqualTo(49 * ONE_CNY);

        // 3. Stale GC-paused node wakes up and attempts a split-brain settlement using old staleEpoch!
        long dropsBefore = ((Number) metrics.snapshot().get("fencedSplitBrainDrops")).longValue();
        accountService.settleAsyncMicroBatchForAdvertiser(adv.getId(), List.of(
                new BillingMessagePayload("EVT-SPLITBRAIN-" + uid(), adv.getId(), camp.getId(), today,
                        "CLICK", 1 * ONE_CNY, true, deadNodeId, staleEpoch, "trace-fenced")
        ));
        long dropsAfter = ((Number) metrics.snapshot().get("fencedSplitBrainDrops")).longValue();

        // Fencing token MUST drop the split-brain event; MySQL balance stays strictly 49.00 CNY!
        assertThat(dropsAfter).isEqualTo(dropsBefore + 1);
        assertThat(getCashAvail(adv.getId())).isEqualTo(49 * ONE_CNY);
    }

    @Test
    void testRtbTwoPhaseTccGspSecondPriceWheelTimeoutAndAntiHanging() throws Exception {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-RTB-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init 50 CNY");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-RTB", "CPC", 2 * ONE_CNY, 40 * ONE_CNY, true);

        // Case A: Reserve maxBid=2.00 CNY -> Commit GSP second-price clearing=1.35 CNY -> 0.65 CNY surplus refunded!
        String resv1 = "RTB-WIN-" + uid();
        RtbTwoPhaseReservationService.ReserveResult r1 = rtbService.reserve(resv1, camp.getId(), 2 * ONE_CNY, 10_000L, today);
        assertThat(r1.reserved()).isTrue();
        assertThat(getRedisBal(adv.getId())).isEqualTo(48 * ONE_CNY);

        RtbTwoPhaseReservationService.CommitResult c1 = rtbService.commit(resv1, camp.getId(), 1_350_000L, "CLICK", today);
        assertThat(c1.committed()).isTrue();
        assertThat(c1.settledMicros()).isEqualTo(1_350_000L);
        assertThat(c1.refundedSurplusMicros()).isEqualTo(650_000L);
        assertThat(getRedisBal(adv.getId())).isEqualTo(48_650_000L);

        awaitSettledSpend(camp.getId(), today, 1_350_000L, 5000L);

        // Case B: HashedWheelTimer auto-expiration after 250ms releases frozen 3.00 CNY & blocks late Commit
        String resvTimeout = "RTB-TIMEOUT-" + uid();
        RtbTwoPhaseReservationService.ReserveResult r2 = rtbService.reserve(resvTimeout, camp.getId(), 3 * ONE_CNY, 250L, today);
        assertThat(r2.reserved()).isTrue();
        assertThat(getRedisBal(adv.getId())).isEqualTo(45_650_000L);

        Thread.sleep(450L); // Wait for Netty HashedWheelTimer tick to auto-expire
        assertThat(getRedisBal(adv.getId())).isEqualTo(48_650_000L);

        RtbTwoPhaseReservationService.CommitResult lateCommit = rtbService.commit(resvTimeout, camp.getId(), 2 * ONE_CNY, "CLICK", today);
        assertThat(lateCommit.committed()).isFalse();
        assertThat(lateCommit.state()).isEqualTo("ALREADY_EXPIRED");

        // Case C: TCC Empty-Rollback & Anti-Hanging (Cancel arrives BEFORE network-delayed Try!)
        String resvHang = "RTB-HANG-" + uid();
        RtbTwoPhaseReservationService.CancelResult emptyCancel = rtbService.cancelOrExpire(
                resvHang, adv.getId(), camp.getId(), today, false);
        assertThat(emptyCancel.state()).isEqualTo("EMPTY_ROLLBACK_GUARDED");
        assertThat(getRedisBal(adv.getId())).isEqualTo(48_650_000L);

        RtbTwoPhaseReservationService.ReserveResult delayedTry = rtbService.reserve(
                resvHang, camp.getId(), 2 * ONE_CNY, 5000L, today);
        assertThat(delayedTry.reserved()).isFalse();
        assertThat(delayedTry.state()).isEqualTo("ANTI_HANGING_REJECTED");
        assertThat(getRedisBal(adv.getId())).isEqualTo(48_650_000L);
    }

    @Test
    void testKafkaOutageLocalOutboxFallbackTraceHeaderAndPoisonPillDltIsolation() throws Exception {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-KafkaHA-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init 50 CNY");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-KafkaHA", "CPC", 1 * ONE_CNY, 30 * ONE_CNY, true);

        // 1. Verify X-Trace-Id HTTP Filter propagation & Simulated Kafka Outage -> Local Outbox Fallback (Zero Lost Orders!)
        billingEngine.setSimulateKafkaOutage(true);
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Trace-Id", "trace-ha-check-001");
        Map<String, Object> reqBody = Map.of(
                "eventId", "EVT-HA-1-" + uid(),
                "campaignId", camp.getId(),
                "eventType", "CLICK",
                "costMicros", 1 * ONE_CNY,
                "mode", BillingMode.V3_LEASE_MICROBATCH.name()
        );
        ResponseEntity<Map> httpResp = restTemplate.postForEntity("/api/v1/billing/events", new HttpEntity<>(reqBody, headers), Map.class);
        assertThat(httpResp.getStatusCode().value()).isEqualTo(200);
        assertThat(httpResp.getHeaders().getFirst("X-Trace-Id")).isEqualTo("trace-ha-check-001");
        assertThat(httpResp.getBody()).containsEntry("accepted", true);

        // Recover Kafka & trigger Outbox Relay -> 1.00 CNY settles cleanly into MySQL!
        billingEngine.setSimulateKafkaOutage(false);
        outboxRelayScheduler.relayPendingOutbox();
        awaitSettledSpend(camp.getId(), today, 1 * ONE_CNY, 5000L);

        // 2. Inject a corrupted Poison-Pill JSON record alongside a valid click on the same partition
        String poisonPayload = "{\"corrupted_poison_json\": true, \"rawCostMicros\": -999}";
        kafkaTemplate.send(props.getKafka().getBillingTopic(), String.valueOf(adv.getId()), poisonPayload);
        billingEngine.processBillingEvent("EVT-HA-2-" + uid(), camp.getId(), "CLICK", 1 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);

        // Valid click MUST NOT be blocked by the poison record -> settles to 2.00 CNY total!
        awaitSettledSpend(camp.getId(), today, 2 * ONE_CNY, 5000L);

        // Wait for DLT consumer to persist the poison record into recon_diff (batchNo = "DLT-" + today)
        String dltBatch = "DLT-" + today;
        long deadline = System.currentTimeMillis() + 5000L;
        List<ReconDiff> dltTickets = List.of();
        while (System.currentTimeMillis() < deadline) {
            dltTickets = reconMapper.findReconDiffsByBatch(dltBatch);
            if (!dltTickets.isEmpty()) {
                break;
            }
            Thread.sleep(100L);
        }
        assertThat(dltTickets).isNotEmpty();
        assertThat(dltTickets.getFirst().getDiffType()).isEqualTo("KAFKA_DLT_POISON");
        assertThat(dltTickets.getFirst().getRepairStatus()).isEqualTo("MANUAL_REVIEW");
    }

    private void awaitSettledSpend(long campId, LocalDate bizDate, long expectedMicros, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (billingEventMapper.sumSettledChargeByCampaignAndDate(campId, bizDate) >= expectedMicros) {
                return;
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        assertThat(billingEventMapper.sumSettledChargeByCampaignAndDate(campId, bizDate)).isEqualTo(expectedMicros);
    }

    private long getRedisBal(long advId) {
        String s = redisTemplate.opsForValue().get(RedisKeyHelper.balKey(advId));
        return s != null ? Long.parseLong(s) : 0L;
    }

    private long getCashAvail(long advId) {
        return subAccountMapper.findByAdvertiserAndType(advId, AccountType.CASH.name()).getAvailableMicros();
    }

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
