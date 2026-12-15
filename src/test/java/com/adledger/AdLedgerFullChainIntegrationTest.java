package com.adledger;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.billing.RealtimeBillingEngine;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.recon.ReconciliationAndStatementService;
import com.adledger.application.refund.AntiFraudRefundService;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingMode;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.Advertiser;
import com.adledger.domain.entity.DailyStatement;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.SubAccount;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AdLedgerFullChainIntegrationTest {

    private static final long ONE_CNY = 1_000_000L;

    @Autowired private AccountLedgerService accountService;
    @Autowired private CampaignBudgetService campaignService;
    @Autowired private RealtimeBillingEngine billingEngine;
    @Autowired private AntiFraudRefundService refundService;
    @Autowired private ReconciliationAndStatementService reconService;
    @Autowired private SubAccountMapper subAccountMapper;
    @Autowired private AdCampaignMapper campaignMapper;
    @Autowired private BillingEventMapper billingEventMapper;
    @Autowired private StringRedisTemplate redisTemplate;

    @BeforeEach
    void resetEngineState() {
        billingEngine.setSimulateRedisOutage(false);
        billingEngine.resetLocalBenchmarkState();
    }

    @Test
    void testDualLedgerIdempotentFundingAndTwoPhaseWithdrawal() {
        Advertiser adv = accountService.createAdvertiser("Brand-DualLedger-" + uid(), 500 * ONE_CNY);
        String orderNo = "PAY-" + uid();

        // Idempotent recharge callback
        assertThat(accountService.fundAccount(adv.getId(), AccountType.CASH, orderNo, 100 * ONE_CNY, "Alipay recharge")).isTrue();
        assertThat(accountService.fundAccount(adv.getId(), AccountType.CASH, orderNo, 100 * ONE_CNY, "Duplicate callback")).isFalse();
        assertThat(accountService.fundAccount(adv.getId(), AccountType.GRANT, "GRANT-" + uid(), 30 * ONE_CNY, "Q4 rebate")).isTrue();

        assertThat(getRedisBal(adv.getId())).isEqualTo(130 * ONE_CNY);

        // Phase 1: Freeze 40 CNY withdrawal -> online available drops from 130 to 90 CNY
        String wd1 = "WD-" + uid();
        assertThat(accountService.applyWithdrawFreeze(adv.getId(), wd1, 40 * ONE_CNY)).isTrue();
        assertThat(getRedisBal(adv.getId())).isEqualTo(90 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(60 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.FROZEN).getFrozenMicros()).isEqualTo(40 * ONE_CNY);

        // Phase 2b: Reject withdrawal -> restores 40 CNY to CASH and Redis
        assertThat(accountService.rejectWithdrawUnfreeze(adv.getId(), wd1, 40 * ONE_CNY)).isTrue();
        assertThat(getRedisBal(adv.getId())).isEqualTo(130 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(100 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.FROZEN).getFrozenMicros()).isZero();

        // Phase 2a: Freeze and approve/settle 25 CNY withdrawal
        String wd2 = "WD-" + uid();
        assertThat(accountService.applyWithdrawFreeze(adv.getId(), wd2, 25 * ONE_CNY)).isTrue();
        assertThat(accountService.settleWithdraw(adv.getId(), wd2, 25 * ONE_CNY)).isTrue();
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(75 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.FROZEN).getFrozenMicros()).isZero();
        assertThat(getRedisBal(adv.getId())).isEqualTo(105 * ONE_CNY);
    }

    @Test
    void testGrantFirstSplitAndProportionalAntiFraudReversalAndCrossDayRule() {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-SplitRefund-" + uid(), 200 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.GRANT, "G-" + uid(), 3 * ONE_CNY, "Grant 3 CNY");
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 10 * ONE_CNY, "Cash 10 CNY");

        // Campaign daily budget = 5 CNY, CPC bid = 5 CNY -> 1 click exhausts daily budget!
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-Split", "CPC", 5 * ONE_CNY, 5 * ONE_CNY, true);

        String evt1 = "EVT-SPLIT-" + uid();
        RealtimeBillingEngine.BillingDecision dec = billingEngine.processBillingEvent(
                evt1, camp.getId(), "CLICK", 5 * ONE_CNY, today, BillingMode.V1_MYSQL_LOCK);
        assertThat(dec.accepted()).isTrue();

        // Verify GRANT (3 CNY) exhausted first, remaining 2 CNY deducted from CASH (10 -> 8 CNY)
        assertThat(getSub(adv.getId(), AccountType.GRANT).getAvailableMicros()).isZero();
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(8 * ONE_CNY);

        // Next click must fail because daily budget (5 CNY) is reached -> campaign transitions to PAUSED_DAILY_BUDGET
        RealtimeBillingEngine.BillingDecision dec2 = billingEngine.processBillingEvent(
                "EVT-OVER-" + uid(), camp.getId(), "CLICK", 5 * ONE_CNY, today, BillingMode.V1_MYSQL_LOCK);
        assertThat(dec2.accepted()).isFalse();
        assertThat(campaignMapper.findById(camp.getId()).getStatus()).isEqualTo(CampaignStatus.PAUSED_DAILY_BUDGET.name());

        // Sync Redis snapshot for reversal test
        redisTemplate.opsForValue().set(RedisKeyHelper.balKey(adv.getId()), String.valueOf(8 * ONE_CNY));
        redisTemplate.opsForValue().set(RedisKeyHelper.campSpentKey(today, adv.getId(), camp.getId()), String.valueOf(5 * ONE_CNY));
        redisTemplate.opsForValue().set(RedisKeyHelper.advSpentKey(today, adv.getId()), String.valueOf(5 * ONE_CNY));
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(adv.getId(), camp.getId()), CampaignStatus.PAUSED_DAILY_BUDGET.name());

        // Same-day anti-fraud reversal: must restore 3 CNY to GRANT and 2 CNY to CASH, replenish daily budget, and wake campaign!
        AntiFraudRefundService.RefundOutcome ref = refundService.reverseFraudEvent(
                evt1, adv.getId(), camp.getId(), today, "Device farm click fraud", today);
        assertThat(ref.status()).isEqualTo("REFUNDED");
        assertThat(ref.refundedGrantMicros()).isEqualTo(3 * ONE_CNY);
        assertThat(ref.refundedCashMicros()).isEqualTo(2 * ONE_CNY);
        assertThat(ref.dailyBudgetReplenished()).isTrue();
        assertThat(getSub(adv.getId(), AccountType.GRANT).getAvailableMicros()).isEqualTo(3 * ONE_CNY);
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(10 * ONE_CNY);
        assertThat(campaignMapper.findById(camp.getId()).getStatus()).isEqualTo(CampaignStatus.ACTIVE.name());

        // Cross-day reversal check: click on today judged tomorrow -> restores balance ONLY, does NOT replenish daily budget
        String evtCross = "EVT-CROSS-" + uid();
        billingEngine.processBillingEvent(evtCross, camp.getId(), "CLICK", 4 * ONE_CNY, today, BillingMode.V1_MYSQL_LOCK);
        AntiFraudRefundService.RefundOutcome crossRef = refundService.reverseFraudEvent(
                evtCross, adv.getId(), camp.getId(), today, "Delayed T+1 offline cluster ban", today.plusDays(1));
        assertThat(crossRef.status()).isEqualTo("REFUNDED");
        assertThat(crossRef.dailyBudgetReplenished()).isFalse();
    }

    @Test
    void testOutOfOrderTombstoneBlocksLateBillingSettlementAndRollsBackRedis() {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-Tombstone-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-Tombstone", "CPC", 2 * ONE_CNY, 50 * ONE_CNY, true);

        String lateEventId = "EVT-LATE-" + uid();
        // Simulate Redis having pre-deducted 2 CNY before Kafka message was delayed
        redisTemplate.opsForValue().decrement(RedisKeyHelper.balKey(adv.getId()), 2 * ONE_CNY);
        redisTemplate.opsForValue().increment(RedisKeyHelper.campSpentKey(today, adv.getId(), camp.getId()), 2 * ONE_CNY);
        redisTemplate.opsForValue().increment(RedisKeyHelper.advSpentKey(today, adv.getId()), 2 * ONE_CNY);

        // Anti-fraud cancellation arrives BEFORE billing event settles in MySQL
        AntiFraudRefundService.RefundOutcome tomb = refundService.reverseFraudEvent(
                lateEventId, adv.getId(), camp.getId(), today, "Real-time bot signature", today);
        assertThat(tomb.status()).isEqualTo("TOMBSTONE_CREATED");

        // Now delayed Kafka billing message arrives at DB consumer
        accountService.settleAsyncMicroBatchForAdvertiser(adv.getId(), List.of(
                new BillingMessagePayload(lateEventId, adv.getId(), camp.getId(), today, "CLICK", 2 * ONE_CNY, true)
        ));

        // MySQL CASH balance must remain untouched (50 CNY), and pre-deducted 2 CNY in Redis must be rolled back to 50 CNY!
        assertThat(getSub(adv.getId(), AccountType.CASH).getAvailableMicros()).isEqualTo(50 * ONE_CNY);
        assertThat(getRedisBal(adv.getId())).isEqualTo(50 * ONE_CNY);
    }

    @Test
    void testWoolPullerLowBudgetHighBidZeroOverdeliveryAndPlatformCompensation() throws Exception {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-WoolPuller-" + uid(), 500 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 200 * ONE_CNY, "Init");

        // Classic wool-puller trap: 50 CNY daily budget paired with 40 CNY CPC bid under 32 concurrent threads!
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "WoolPuller-50-40", "CPC", 40 * ONE_CNY, 50 * ONE_CNY, true);

        int threads = 32;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger acceptedCnt = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    RealtimeBillingEngine.BillingDecision d = billingEngine.processBillingEvent(
                            "EVT-WP-" + camp.getId() + "-" + idx + "-" + uid(),
                            camp.getId(), "CLICK", 40 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);
                    if (d.accepted()) {
                        acceptedCnt.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        // Strictly 1 click (40 CNY <= 50 CNY) admitted, 31 clicks rejected -> 0% over-delivery!
        assertThat(acceptedCnt.get()).isEqualTo(1);

        // Wait for async Kafka consumer to settle in MySQL
        awaitSettledSpend(camp.getId(), today, 40 * ONE_CNY, 5000);

        // Verify Over-delivery Platform Compensation rule when in-flight event exceeds budget cap:
        // Campaign has 10 CNY daily budget left; an in-flight settled event of 15 CNY arrives ->
        // Advertiser must ONLY be charged 10 CNY (capped at 50 CNY daily budget), and 5 CNY booked to PLATFORM_COMPENSATION!
        accountService.settleAsyncMicroBatchForAdvertiser(adv.getId(), List.of(
                new BillingMessagePayload("EVT-OVERCOMP-" + uid(), adv.getId(), camp.getId(), today, "CLICK", 15 * ONE_CNY, false)
        ));
        assertThat(billingEventMapper.sumSettledChargeByCampaignAndDate(camp.getId(), today)).isEqualTo(50 * ONE_CNY);
        assertThat(billingEventMapper.sumPlatformCompByCampaignAndDate(camp.getId(), today)).isEqualTo(5 * ONE_CNY);
    }

    @Test
    void testSentinelRedisOutageFallbackAndThreeWayReconciliationAndDayCut() {
        LocalDate today = LocalDate.now();
        Advertiser adv = accountService.createAdvertiser("Adv-Recon-" + uid(), 100 * ONE_CNY);
        accountService.fundAccount(adv.getId(), AccountType.CASH, "C-" + uid(), 50 * ONE_CNY, "Init");
        AdCampaign camp = campaignService.createCampaign(adv.getId(), "Camp-Recon", "CPC", 1 * ONE_CNY, 20 * ONE_CNY, true);

        // Simulate Redis outage -> Sentinel circuit breaker falls back to bounded 2.00 CNY local emergency quota
        billingEngine.setSimulateRedisOutage(true);
        RealtimeBillingEngine.BillingDecision d1 = billingEngine.processBillingEvent(
                "EVT-FB-1-" + uid(), camp.getId(), "CLICK", 1 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);
        RealtimeBillingEngine.BillingDecision d2 = billingEngine.processBillingEvent(
                "EVT-FB-2-" + uid(), camp.getId(), "CLICK", 1 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);
        RealtimeBillingEngine.BillingDecision d3 = billingEngine.processBillingEvent(
                "EVT-FB-3-" + uid(), camp.getId(), "CLICK", 1 * ONE_CNY, today, BillingMode.V3_LEASE_MICROBATCH);
        billingEngine.setSimulateRedisOutage(false);

        assertThat(d1.accepted()).isTrue();
        assertThat(d1.path()).isEqualTo("SENTINEL_EMERGENCY_QUOTA");
        assertThat(d2.accepted()).isTrue();
        assertThat(d3.accepted()).isFalse(); // Exceeds 2.00 CNY emergency fallback cap!

        awaitSettledSpend(camp.getId(), today, 2 * ONE_CNY, 5000);

        // Because those 2 CNY clicks bypassed Redis during simulated Redis outage, Redis online balance (50 CNY)
        // and Redis campSpent (0 CNY) have drifted from MySQL authoritative ledger (48 CNY balance, 2 CNY spent)!
        // Run 3-Way Reconciliation with autoRepair=true:
        ReconciliationAndStatementService.ReconReport report1 = reconService.runThreeWayReconciliation(today, true);
        assertThat(report1.discrepanciesFound()).isGreaterThanOrEqualTo(2);
        assertThat(report1.autoRepairedCount()).isEqualTo(report1.discrepanciesFound());

        // Re-run 3-Way Reconciliation immediately -> 0 discrepancies across the entire database & Redis!
        ReconciliationAndStatementService.ReconReport report2 = reconService.runThreeWayReconciliation(today, true);
        assertThat(report2.discrepanciesFound()).isZero();
        assertThat(getRedisBal(adv.getId())).isEqualTo(48 * ONE_CNY);

        // Verify T+1 Daily Statement & Cursor Deep Pagination
        List<DailyStatement> statements = reconService.getDailyStatements(adv.getId(), today);
        assertThat(statements).hasSize(1);
        assertThat(statements.getFirst().getCashCostMicros()).isEqualTo(2 * ONE_CNY);

        List<LedgerEntry> page1 = reconService.queryLedgerCursorPage(adv.getId(), null, 1);
        assertThat(page1).hasSize(1);
        List<LedgerEntry> page2 = reconService.queryLedgerCursorPage(adv.getId(), page1.getFirst().getId(), 10);
        assertThat(page2).isNotEmpty();

        // Verify Midnight Day-Cut wakes PAUSED_DAILY_BUDGET campaigns (and NOT PAUSED_MANUAL)
        campaignService.updateCampaignStatus(camp.getId(), CampaignStatus.PAUSED_DAILY_BUDGET);
        int resumed = campaignService.executeMidnightDayCut(today.plusDays(1));
        assertThat(resumed).isGreaterThanOrEqualTo(1);
        assertThat(campaignMapper.findById(camp.getId()).getStatus()).isEqualTo(CampaignStatus.ACTIVE.name());
    }

    private void awaitSettledSpend(long campId, LocalDate bizDate, long expectedMicros, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (billingEventMapper.sumSettledChargeByCampaignAndDate(campId, bizDate) >= expectedMicros) {
                return;
            }
            try {
                Thread.sleep(50);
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

    private SubAccount getSub(long advId, AccountType type) {
        return subAccountMapper.findByAdvertiserAndType(advId, type.name());
    }

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
