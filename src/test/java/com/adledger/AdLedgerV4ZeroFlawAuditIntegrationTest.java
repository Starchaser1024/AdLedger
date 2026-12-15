package com.adledger;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.billing.RealtimeBillingEngine;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.grant.GrantLotFefoService;
import com.adledger.application.recon.ReconciliationAndStatementService;
import com.adledger.application.refund.AntiFraudRefundService;
import com.adledger.application.rtb.RtbTwoPhaseReservationService;
import com.adledger.application.sharding.DualDatabaseShardRouter;
import com.adledger.application.sharding.ShardedLedgerService;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingMode;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.Advertiser;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.GrantLot;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.GrantLotMapper;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.outbox.OutboxRelayScheduler;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import io.lettuce.core.cluster.SlotHash;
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

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AdLedgerV4ZeroFlawAuditIntegrationTest {

    private static final long ONE_CNY = 1_000_000L;

    @Autowired private AccountLedgerService accountService;
    @Autowired private CampaignBudgetService campaignService;
    @Autowired private RealtimeBillingEngine billingEngine;
    @Autowired private RtbTwoPhaseReservationService rtbService;
    @Autowired private AntiFraudRefundService refundService;
    @Autowired private GrantLotFefoService grantLotService;
    @Autowired private ReconciliationAndStatementService reconService;
    @Autowired private ShardedLedgerService shardedLedgerService;
    @Autowired private DualDatabaseShardRouter shardRouter;
    @Autowired private OutboxRelayScheduler outboxRelayScheduler;
    @Autowired private OutboxAndReconMapper outboxMapper;
    @Autowired private BillingEventMapper billingEventMapper;
    @Autowired private GrantLotMapper grantLotMapper;
    @Autowired private AdCampaignMapper campaignMapper;
    @Autowired private SubAccountMapper subAccountMapper;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private TestRestTemplate restTemplate;

    @Test
    void testRedisClusterCrc16SingleSlotProofAcrossAllMultiKeyLuaScripts() {
        LocalDate d = LocalDate.of(2026, 12, 15);
        for (long advId : new long[]{1L, 42L, 999L, 100_007L}) {
            long campId = advId * 10 + 3;
            List<List<String>> allLuaKeySets = List.of(
                    // 1. acquire_lease_or_deduct.lua (10 keys)
                    List.of(
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.advCapKey(advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.campCapKey(advId, campId),
                            RedisKeyHelper.campStatusKey(advId, campId),
                            RedisKeyHelper.dedupKey(d, advId, "evt-1"),
                            RedisKeyHelper.leaseHoldKey(d, advId, campId),
                            RedisKeyHelper.leaseExpKey(d, advId),
                            RedisKeyHelper.leaseEpochKey(d, advId, campId)
                    ),
                    // 2. lease_heartbeat.lua (3 keys)
                    List.of(
                            RedisKeyHelper.leaseHoldKey(d, advId, campId),
                            RedisKeyHelper.leaseExpKey(d, advId),
                            RedisKeyHelper.leaseFencedKey(d, advId, campId, "node-a")
                    ),
                    // 3. release_lease.lua (5 keys)
                    List.of(
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.leaseHoldKey(d, advId, campId),
                            RedisKeyHelper.leaseExpKey(d, advId)
                    ),
                    // 4. reap_expired_lease.lua (8 keys)
                    List.of(
                            RedisKeyHelper.leaseExpKey(d, advId),
                            RedisKeyHelper.leaseHoldKey(d, advId, campId),
                            RedisKeyHelper.leaseFencedKey(d, advId, campId, "node-a"),
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.campCapKey(advId, campId),
                            RedisKeyHelper.campStatusKey(advId, campId)
                    ),
                    // 5. refund_budget.lua (5 keys)
                    List.of(
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.campCapKey(advId, campId),
                            RedisKeyHelper.campStatusKey(advId, campId)
                    ),
                    // 6. rtb_reserve.lua (8 keys)
                    List.of(
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.advCapKey(advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.campCapKey(advId, campId),
                            RedisKeyHelper.campStatusKey(advId, campId),
                            RedisKeyHelper.rtbResvKey(advId, "resv-1"),
                            RedisKeyHelper.rtbExpKey(d, advId)
                    ),
                    // 7. rtb_commit.lua & rtb_cancel.lua (5 keys)
                    List.of(
                            RedisKeyHelper.rtbResvKey(advId, "resv-1"),
                            RedisKeyHelper.balKey(advId),
                            RedisKeyHelper.advSpentKey(d, advId),
                            RedisKeyHelper.campSpentKey(d, advId, campId),
                            RedisKeyHelper.rtbExpKey(d, advId)
                    ),
                    // 8. claim_lease_settlement.lua (4 keys)
                    List.of(
                            RedisKeyHelper.leaseHoldKey(d, advId, campId),
                            RedisKeyHelper.leaseFencedKey(d, advId, campId, "node-a"),
                            RedisKeyHelper.leaseExpKey(d, advId),
                            RedisKeyHelper.leaseClaimedKey(d, advId)
                    )
            );

            int expectedSlot = SlotHash.getSlot(RedisKeyHelper.hashTag(advId));
            for (List<String> keyList : allLuaKeySets) {
                Set<Integer> slots = keyList.stream().map(SlotHash::getSlot).collect(Collectors.toSet());
                assertThat(slots)
                        .as("All keys in Lua transaction for advId=%d must hash to identical Redis Cluster CRC16 slot", advId)
                        .containsExactly(expectedSlot);
            }
        }
    }

    @Test
    void testTombstoneAtMostOnceRollbackAndPausedManualImmunity() {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-TombOnce-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-TombOnce", "CPC", 3 * ONE_CNY, 50 * ONE_CNY, true);

        String evtId = "EVT-TOMB-ONCE-" + uid();
        redisTemplate.opsForValue().decrement(RedisKeyHelper.balKey(adv.getId()), 3 * ONE_CNY);
        redisTemplate.opsForValue().increment(RedisKeyHelper.campSpentKey(today, adv.getId(), camp.getId()), 3 * ONE_CNY);
        redisTemplate.opsForValue().increment(RedisKeyHelper.advSpentKey(today, adv.getId()), 3 * ONE_CNY);

        assertThat(refundService.reverseFraudEvent(evtId, adv.getId(), camp.getId(), today, "Bot click", today).status())
                .isEqualTo("TOMBSTONE_CREATED");

        BillingMessagePayload lateMsg = new BillingMessagePayload(
                evtId, adv.getId(), camp.getId(), today, "CLICK", 3 * ONE_CNY, true);

        // Deliver late Kafka billing event THREE times (simulating at-least-once Kafka redelivery / Outbox replay)
        accountService.settleAsyncPartitionBatch(0, List.of(lateMsg));
        accountService.settleAsyncPartitionBatch(0, List.of(lateMsg));
        accountService.settleAsyncPartitionBatch(0, List.of(lateMsg));

        // Redis balance MUST be restored to 50 CNY (strictly ONCE), NEVER 53 or 56 CNY!
        assertThat(getRedisBal(adv.getId())).isEqualTo(50 * ONE_CNY);

        // Verify PAUSED_MANUAL immunity: manually paused campaign must NEVER be resurrected by recharge or day-cut!
        campaignService.updateCampaignStatus(camp.getId(), CampaignStatus.PAUSED_MANUAL);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C2-" + uid(), 10 * ONE_CNY, "Topup while manual pause");
        campaignService.executeMidnightDayCut(today.plusDays(1));
        assertThat(campaignMapper.findById(camp.getId()).getStatus()).isEqualTo(CampaignStatus.PAUSED_MANUAL.name());
        assertThat(redisTemplate.opsForValue().get(RedisKeyHelper.campStatusKey(adv.getId(), camp.getId())))
                .isEqualTo(CampaignStatus.PAUSED_MANUAL.name());
    }

    @Test
    void testMainlineUnifiedFefoGrantLotSettlementLotReversalAndExpiredVoucherDefense() {
        LocalDate today = LocalDate.now();
        LocalDateTime now = LocalDateTime.now();
        Advertiser adv = accountService.createAdvertiser("Adv-UnifiedFEFO-" + uid(), 200 * ONE_CNY);
        String lotSoon = "LOT-SOON-" + uid();
        String lotLater = "LOT-LATER-" + uid();

        // Issue 2 CNY short-lived grant + 5 CNY longer grant + 10 CNY cash = 17 CNY total
        assertThat(grantLotService.issueExpiringGrantLot(adv.getId(), lotSoon, 2 * ONE_CNY, now.plusDays(1), "1d voucher")).isTrue();
        assertThat(grantLotService.issueExpiringGrantLot(adv.getId(), lotLater, 5 * ONE_CNY, now.plusDays(30), "30d rebate")).isTrue();
        assertThat(accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 10 * ONE_CNY, "Cash")).isTrue();

        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-UnifiedFEFO", "CPC", 3 * ONE_CNY, 100 * ONE_CNY, true);

        // Mainline V3 billing event of 3.00 CNY -> must consume 2.00 CNY from LOT-SOON (DEPLETED) + 1.00 CNY from LOT-LATER!
        String evt1 = "EVT-MAIN-FEFO-" + uid();
        RealtimeBillingEngine.BillingDecision dec = billingEngine.processBillingEvent(
                evt1, camp.getId(), "CLICK", 3 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);
        assertThat(dec.accepted()).isTrue();
        awaitEventSettled(evt1, 5000L);

        BillingEvent settled = billingEventMapper.findByEventId(evt1);
        assertThat(settled.getGrantDeductedMicros()).isEqualTo(3 * ONE_CNY);
        assertThat(settled.getGrantLotSlices()).isEqualTo(lotSoon + ":2000000," + lotLater + ":1000000");

        GrantLot soonAfterDeduct = grantLotMapper.findByLotNo(lotSoon);
        GrantLot laterAfterDeduct = grantLotMapper.findByLotNo(lotLater);
        assertThat(soonAfterDeduct.getRemainingMicros()).isZero();
        assertThat(soonAfterDeduct.getStatus()).isEqualTo("DEPLETED");
        assertThat(laterAfterDeduct.getRemainingMicros()).isEqualTo(4 * ONE_CNY);

        // Delayed cross-day anti-fraud reversal at T+3 days:
        // LOT-SOON (1-day voucher) has ALREADY EXPIRED at T+3d, whereas LOT-LATER (30-day) is still valid!
        // Reversal must restore 1.00 CNY to LOT-LATER and immediately write off the expired 2.00 CNY LOT-SOON portion!
        AntiFraudRefundService.RefundOutcome rev = refundService.reverseFraudEvent(
                evt1, adv.getId(), camp.getId(), today, "Delayed T+3 fraud ban", today.plusDays(3));
        assertThat(rev.status()).isEqualTo("REFUNDED");
        assertThat(rev.refundedGrantMicros()).isEqualTo(1 * ONE_CNY);

        assertThat(grantLotMapper.findByLotNo(lotSoon).getRemainingMicros()).isZero();
        assertThat(grantLotMapper.findByLotNo(lotLater).getRemainingMicros()).isEqualTo(5 * ONE_CNY);
        assertThat(subAccountMapper.findByAdvertiserAndType(adv.getId(), AccountType.GRANT.name()).getAvailableMicros())
                .isEqualTo(5 * ONE_CNY);

        // 5-Way Financial Trial-Balance Reconciliation must report ZERO discrepancies across SubAccount, GrantLot, Journal, Redis & Platform!
        ReconciliationAndStatementService.ReconReport recon = reconService.runThreeWayReconciliation(today, true);
        assertThat(recon.discrepanciesFound()).isZero();
    }

    @Test
    void testRtbL2DurableZsetReaperRecoversOrphanedCrashedNodeReservation() throws Exception {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-RtbCrash-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 40 * ONE_CNY, "Init");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-RtbCrash", "CPC", 4 * ONE_CNY, 40 * ONE_CNY, true);

        // Simulate Node-1 crashing (kill -9) immediately after reserving 4.00 CNY (no local HashedWheelTimer armed!)
        String orphanResv = "RTB-ORPHAN-" + uid();
        RtbTwoPhaseReservationService.ReserveResult res = rtbService.reserveWithoutLocalWheelForCrashTest(
                orphanResv, camp.getId(), 4 * ONE_CNY, 150L, today);
        assertThat(res.reserved()).isTrue();
        assertThat(getRedisBal(adv.getId())).isEqualTo(36 * ONE_CNY);

        Thread.sleep(250L);
        long released = rtbService.reapOrphanedRtbReservationsForDate(today, 50L);
        assertThat(released).isGreaterThanOrEqualTo(4 * ONE_CNY);
        assertThat(getRedisBal(adv.getId())).isEqualTo(40 * ONE_CNY);

        // Late commit after L2 Reaper expiration must be rejected cleanly
        RtbTwoPhaseReservationService.CommitResult late = rtbService.commit(orphanResv, camp.getId(), 3 * ONE_CNY, "CLICK", today);
        assertThat(late.committed()).isFalse();
        assertThat(late.state()).isEqualTo("ALREADY_EXPIRED");
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDualPhysicalDatabaseIsolationSkipLockedOutboxAndIdempotencyPayloadMismatch() throws Exception {
        // 1. Verify shards {0,1} route to ds0 (`ad_ledger`) and shards {2,3} route physically to ds1 (`ad_ledger_ds1`)
        long baseAdv = (System.currentTimeMillis() & ~3L);
        ShardedLedgerService.ShardedWriteResult w0 = shardedLedgerService.persistGeneticShardedBilling(
                baseAdv, 1001L, 1L, "CASH", ONE_CNY, 10 * ONE_CNY, 9 * ONE_CNY, System.nanoTime());
        ShardedLedgerService.ShardedWriteResult w3 = shardedLedgerService.persistGeneticShardedBilling(
                baseAdv + 3, 1004L, 2L, "CASH", ONE_CNY, 10 * ONE_CNY, 9 * ONE_CNY, System.nanoTime());

        assertThat(w0.physicalDataSource()).isEqualTo(DualDatabaseShardRouter.DS0);
        assertThat(w3.physicalDataSource()).isEqualTo(DualDatabaseShardRouter.DS1);

        Integer inDs1 = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM ad_ledger_ds1.billing_event_3 WHERE event_id = ?", Integer.class, w3.geneticEventId());
        Integer inDs0Table3 = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM ad_ledger.billing_event_3 WHERE event_id = ?", Integer.class, w3.geneticEventId());
        assertThat(inDs1).isEqualTo(1);
        assertThat(inDs0Table3).isZero();
        assertThat(shardedLedgerService.findByEventIdOnly(w3.geneticEventId())).isNotNull();

        // 2. Verify MySQL 8.0 `FOR UPDATE SKIP LOCKED` concurrent multi-worker Outbox claim sends each event strictly ONCE
        int batchCount = 24;
        String prefix = "SKIP-LOCK-" + uid() + "-";
        for (int i = 0; i < batchCount; i++) {
            OutboxEvent ev = new OutboxEvent();
            ev.setEventKey(prefix + i);
            ev.setTopic("ad-account-events");
            ev.setShardingKey(String.valueOf(i + 1));
            ev.setPayload("{\"seq\":" + i + "}");
            ev.setStatus("PENDING");
            ev.setRetryCount(0);
            outboxMapper.insertOutbox(ev);
        }

        ExecutorService relayPool = Executors.newFixedThreadPool(6);
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger totalRelayed = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < 6; w++) {
            futures.add(relayPool.submit(() -> {
                try {
                    gate.await();
                    totalRelayed.addAndGet(outboxRelayScheduler.relayPendingOutbox());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        gate.countDown();
        for (Future<?> f : futures) {
            f.get(15, TimeUnit.SECONDS);
        }
        relayPool.shutdown();

        Integer sentInDb = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE event_key LIKE ? AND status = 'SENT'",
                Integer.class, prefix + "%");
        assertThat(sentInDb).isEqualTo(batchCount);
        assertThat(totalRelayed.get()).isGreaterThanOrEqualTo(batchCount);

        // 3. Verify @Idempotent SHA-256 payload mismatch returns HTTP 422 Unprocessable Entity
        String idemKey = "idem-tamper-" + uid();
        HttpHeaders h = new HttpHeaders();
        h.set("Idempotency-Key", idemKey);
        ResponseEntity<Map> ok1 = restTemplate.postForEntity("/api/v1/advertisers",
                new HttpEntity<>(Map.of("name", "TamperAdv", "dailyBudgetMicros", 100 * ONE_CNY), h), Map.class);
        assertThat(ok1.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Reuse the SAME Idempotency-Key with a tampered dailyBudgetMicros (999 CNY instead of 100 CNY) -> MUST reject 422!
        ResponseEntity<Map> tampered = restTemplate.postForEntity("/api/v1/advertisers",
                new HttpEntity<>(Map.of("name", "TamperAdv", "dailyBudgetMicros", 999 * ONE_CNY), h), Map.class);
        assertThat(tampered.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(tampered.getBody().get("error")).isEqualTo("IDEMPOTENCY_PAYLOAD_MISMATCH");
    }

    private void awaitEventSettled(String eventId, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            BillingEvent ev = billingEventMapper.findByEventId(eventId);
            if (ev != null && "SETTLED".equals(ev.getStatus())) {
                return;
            }
            try {
                Thread.sleep(40L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        assertThat(billingEventMapper.findByEventId(eventId)).isNotNull();
    }

    private long getRedisBal(long advId) {
        String s = redisTemplate.opsForValue().get(RedisKeyHelper.balKey(advId));
        return s != null ? Long.parseLong(s) : 0L;
    }

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
