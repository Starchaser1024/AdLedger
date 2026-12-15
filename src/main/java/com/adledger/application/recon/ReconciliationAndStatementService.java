package com.adledger.application.recon;

import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.AccountType;
import com.adledger.domain.entity.*;
import com.adledger.infrastructure.mapper.*;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Service
public class ReconciliationAndStatementService {

    public record ReconReport(
            String batchNo,
            LocalDate bizDate,
            int advertisersChecked,
            int discrepanciesFound,
            int autoRepairedCount,
            int statementsGenerated,
            List<ReconDiff> diffs
    ) {}

    private final CampaignStatusCache statusCache;
    private final AdvertiserMapper advertiserMapper;
    private final SubAccountMapper subAccountMapper;
    private final SubAccountBucketMapper bucketMapper;
    private final GrantLotMapper grantLotMapper;
    private final LedgerEntryMapper ledgerEntryMapper;
    private final AdCampaignMapper campaignMapper;
    private final BillingEventMapper billingEventMapper;
    private final OutboxAndReconMapper outboxAndReconMapper;
    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> calibrateSnapshotScript;
    private final RedissonClient redissonClient;
    private final ThreadPoolExecutor reconExecutor;
    private final AdLedgerMetrics metrics;

    public ReconciliationAndStatementService(CampaignStatusCache statusCache,
                                             AdvertiserMapper advertiserMapper,
                                             SubAccountMapper subAccountMapper,
                                             SubAccountBucketMapper bucketMapper,
                                             GrantLotMapper grantLotMapper,
                                             LedgerEntryMapper ledgerEntryMapper,
                                             AdCampaignMapper campaignMapper,
                                             BillingEventMapper billingEventMapper,
                                             OutboxAndReconMapper outboxAndReconMapper,
                                             StringRedisTemplate redisTemplate,
                                             DefaultRedisScript<Long> calibrateSnapshotScript,
                                             RedissonClient redissonClient,
                                             @Qualifier("reconExecutor") ThreadPoolExecutor reconExecutor,
                                             AdLedgerMetrics metrics) {
        this.statusCache = statusCache;
        this.advertiserMapper = advertiserMapper;
        this.subAccountMapper = subAccountMapper;
        this.bucketMapper = bucketMapper;
        this.grantLotMapper = grantLotMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.billingEventMapper = billingEventMapper;
        this.outboxAndReconMapper = outboxAndReconMapper;
        this.redisTemplate = redisTemplate;
        this.calibrateSnapshotScript = calibrateSnapshotScript;
        this.redissonClient = redissonClient;
        this.reconExecutor = reconExecutor;
        this.metrics = metrics;
    }

    /**
     * Five-Way Financial Trial-Balance & Conservation Reconciliation (AdLedger v4.0):
     * 1. SubAccount (CASH / GRANT / FROZEN) vs Immutable LedgerEntry Double-Entry Net Flow
     * 2. Active GrantLot FEFO Remaining Balance Invariant vs GRANT SubAccount
     * 3. Redis `{adv:<id>}:bal` vs MySQL (GRANT + CASH) Available Balance (auto-repaired via Lua delta calibration)
     * 4. Redis `{adv:<id>}:camp:spent` AND `{adv:<id>}:adv:spent` vs MySQL Settled BillingEvent Sums (auto-repaired)
     * 5. Global Platform Trial Balance: (Platform Master + 8 Striped Buckets) == Platform Journal Flow == Settled Billing Sum!
     */
    public ReconReport runThreeWayReconciliation(LocalDate bizDate, boolean autoRepair) {
        LocalDate targetDate = (bizDate != null) ? bizDate : LocalDate.now();
        String batchNo = "RECON-" + targetDate + "-" + UUID.randomUUID().toString().substring(0, 8);
        RLock lock = redissonClient.getLock("ad:lock:recon:" + targetDate);
        boolean locked = false;
        try {
            locked = lock.tryLock(5, TimeUnit.SECONDS);
            if (!locked) {
                throw new IllegalStateException("Reconciliation already in progress for " + targetDate);
            }

            // Step 1: Broadcast cluster-wide lease recall across ALL gateway JVM nodes before comparing watermarks
            statusCache.publishClusterRecallAllLeases();

            List<Advertiser> advertisers = advertiserMapper.findAllActive();
            List<CompletableFuture<List<ReconDiff>>> futures = new ArrayList<>(advertisers.size());

            for (Advertiser adv : advertisers) {
                futures.add(CompletableFuture.supplyAsync(
                        () -> reconcileSingleAdvertiser(batchNo, targetDate, adv, autoRepair),
                        reconExecutor
                ));
            }

            List<ReconDiff> allDiffs = new ArrayList<>();
            int repaired = 0;
            for (CompletableFuture<List<ReconDiff>> f : futures) {
                List<ReconDiff> advDiffs = f.join();
                for (ReconDiff d : advDiffs) {
                    allDiffs.add(d);
                    if ("AUTO_REPAIRED".equals(d.getRepairStatus())) {
                        repaired++;
                    }
                }
            }

            // Step 2: Global Double-Entry Trial Balance (Platform Revenue & Platform Over-Delivery Compensation)
            allDiffs.addAll(verifyGlobalPlatformTrialBalance(batchNo, targetDate));

            metrics.recordReconDiff(allDiffs.size());

            // Step 3: Build/refresh T+1 daily clearing statements in chunked batches (250 rows/tx)
            List<DailyStatement> statements = billingEventMapper.aggregateDailyStatements(targetDate);
            for (int i = 0; i < statements.size(); i += 250) {
                List<DailyStatement> chunk = statements.subList(i, Math.min(i + 250, statements.size()));
                outboxAndReconMapper.batchUpsertDailyStatements(chunk);
            }

            return new ReconReport(batchNo, targetDate, advertisers.size(),
                    allDiffs.size(), repaired, statements.size(), allDiffs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Reconciliation interrupted", e);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private List<ReconDiff> reconcileSingleAdvertiser(String batchNo, LocalDate bizDate,
                                                      Advertiser adv, boolean autoRepair) {
        List<ReconDiff> diffs = new ArrayList<>();
        List<SubAccount> subs = subAccountMapper.findByAdvertiserId(adv.getId());

        long expectedTotalAvailable = 0L;
        for (SubAccount sub : subs) {
            if ("CASH".equals(sub.getAccountType()) || "GRANT".equals(sub.getAccountType())) {
                expectedTotalAvailable += sub.getAvailableMicros();
                long journalNet = ledgerEntryMapper.sumNetAvailableFlowBySubAccount(sub.getId());
                if (journalNet != sub.getAvailableMicros()) {
                    ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), 0L, "LEDGER_BILLING_MISMATCH",
                            journalNet, sub.getAvailableMicros(), "MANUAL_REVIEW",
                            "SubAccount " + sub.getAccountType() + " balance diverges from immutable ledger_entry sum");
                    outboxAndReconMapper.insertReconDiff(d);
                    diffs.add(d);
                }
                if ("GRANT".equals(sub.getAccountType()) && grantLotMapper.countByAdvertiser(adv.getId()) > 0) {
                    long activeLotSum = grantLotMapper.sumActiveRemainingByAdvertiser(adv.getId());
                    if (activeLotSum > sub.getAvailableMicros()) {
                        ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), 0L, "GRANT_LOT_OVERFLOW",
                                sub.getAvailableMicros(), activeLotSum, "MANUAL_REVIEW",
                                "Active grant_lot sum exceeds GRANT sub_account available balance");
                        outboxAndReconMapper.insertReconDiff(d);
                        diffs.add(d);
                    }
                }
            } else if ("FROZEN".equals(sub.getAccountType())) {
                long frozenJournalNet = ledgerEntryMapper.sumNetFrozenFlowBySubAccount(sub.getId());
                if (frozenJournalNet != sub.getFrozenMicros()) {
                    ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), 0L, "FROZEN_JOURNAL_MISMATCH",
                            frozenJournalNet, sub.getFrozenMicros(), "MANUAL_REVIEW",
                            "FROZEN balance diverges from withdrawal freeze/settle/unfreeze journal sum");
                    outboxAndReconMapper.insertReconDiff(d);
                    diffs.add(d);
                }
            }
        }

        // Cross-check: Redis `{adv:<id>}:bal` vs MySQL (GRANT + CASH) available balance
        String balKey = RedisKeyHelper.balKey(adv.getId());
        long redisBal = parseRedisLong(redisTemplate.opsForValue().get(balKey));
        if (redisBal != expectedTotalAvailable) {
            long delta = expectedTotalAvailable - redisBal;
            String status = "DETECTED";
            if (autoRepair) {
                redisTemplate.execute(calibrateSnapshotScript, List.of(balKey), String.valueOf(delta));
                status = "AUTO_REPAIRED";
            }
            ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), 0L, "REDIS_BALANCE_DRIFT",
                    expectedTotalAvailable, redisBal, status,
                    "Calibrated Redis online balance by delta=" + delta + " micros");
            outboxAndReconMapper.insertReconDiff(d);
            diffs.add(d);
        }

        // Cross-check: Redis `{adv:<id>}:camp:spent` AND `{adv:<id>}:adv:spent` vs MySQL settled billing_event sums
        long dbAdvSpentSum = 0L;
        for (AdCampaign camp : campaignMapper.findByAdvertiserId(adv.getId())) {
            long dbCampSpent = billingEventMapper.sumSettledChargeByCampaignAndDate(camp.getId(), bizDate);
            dbAdvSpentSum += dbCampSpent;
            String campKey = RedisKeyHelper.campSpentKey(bizDate, adv.getId(), camp.getId());
            long redisCampSpent = parseRedisLong(redisTemplate.opsForValue().get(campKey));
            if (redisCampSpent != dbCampSpent) {
                long delta = dbCampSpent - redisCampSpent;
                String status = "DETECTED";
                if (autoRepair) {
                    redisTemplate.execute(calibrateSnapshotScript, List.of(campKey), String.valueOf(delta));
                    status = "AUTO_REPAIRED";
                }
                ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), camp.getId(), "REDIS_SPENT_DRIFT",
                        dbCampSpent, redisCampSpent, status,
                        "Calibrated Redis campaign daily spend by delta=" + delta + " micros");
                outboxAndReconMapper.insertReconDiff(d);
                diffs.add(d);
            }
        }

        String advSpentKey = RedisKeyHelper.advSpentKey(bizDate, adv.getId());
        long redisAdvSpent = parseRedisLong(redisTemplate.opsForValue().get(advSpentKey));
        if (redisAdvSpent != dbAdvSpentSum) {
            long delta = dbAdvSpentSum - redisAdvSpent;
            String status = "DETECTED";
            if (autoRepair) {
                redisTemplate.execute(calibrateSnapshotScript, List.of(advSpentKey), String.valueOf(delta));
                status = "AUTO_REPAIRED";
            }
            ReconDiff d = buildDiff(batchNo, bizDate, adv.getId(), 0L, "REDIS_ADV_SPENT_DRIFT",
                    dbAdvSpentSum, redisAdvSpent, status,
                    "Calibrated Redis advertiser daily spend by delta=" + delta + " micros");
            outboxAndReconMapper.insertReconDiff(d);
            diffs.add(d);
        }

        return diffs;
    }

    private List<ReconDiff> verifyGlobalPlatformTrialBalance(String batchNo, LocalDate bizDate) {
        List<ReconDiff> diffs = new ArrayList<>();
        SubAccount masterRev = subAccountMapper.findByAdvertiserAndType(0L, AccountType.PLATFORM_REVENUE.name());
        SubAccount masterComp = subAccountMapper.findByAdvertiserAndType(0L, AccountType.PLATFORM_COMPENSATION.name());

        long totalRevBalance = (masterRev != null ? masterRev.getAvailableMicros() : 0L)
                + bucketMapper.sumBucketAvailable(0L, AccountType.PLATFORM_REVENUE.name());
        long totalCompBalance = (masterComp != null ? masterComp.getAvailableMicros() : 0L)
                + bucketMapper.sumBucketAvailable(0L, AccountType.PLATFORM_COMPENSATION.name());

        long revJournal = ledgerEntryMapper.sumNetPlatformFlowByType(AccountType.PLATFORM_REVENUE.name());
        long settledCharges = billingEventMapper.sumAllSettledCharge();
        if (totalRevBalance != revJournal || totalRevBalance != settledCharges) {
            ReconDiff d = buildDiff(batchNo, bizDate, 0L, 0L, "PLATFORM_REVENUE_IMBALANCE",
                    settledCharges, totalRevBalance, "MANUAL_REVIEW",
                    "Platform revenue trial balance mismatch: sub+buckets=" + totalRevBalance
                            + ", journal=" + revJournal + ", settledEvents=" + settledCharges);
            outboxAndReconMapper.insertReconDiff(d);
            diffs.add(d);
        }

        long compJournal = ledgerEntryMapper.sumNetPlatformFlowByType(AccountType.PLATFORM_COMPENSATION.name());
        long totalCompEvents = billingEventMapper.sumAllPlatformComp();
        if (totalCompBalance != compJournal || totalCompBalance != totalCompEvents) {
            ReconDiff d = buildDiff(batchNo, bizDate, 0L, 0L, "PLATFORM_COMP_IMBALANCE",
                    totalCompEvents, totalCompBalance, "MANUAL_REVIEW",
                    "Platform compensation trial balance mismatch: sub+buckets=" + totalCompBalance
                            + ", journal=" + compJournal + ", compEvents=" + totalCompEvents);
            outboxAndReconMapper.insertReconDiff(d);
            diffs.add(d);
        }
        return diffs;
    }

    public List<LedgerEntry> queryLedgerCursorPage(long advertiserId, Long cursorId, int limit) {
        int safeLimit = Math.min(Math.max(limit, 1), 500);
        return ledgerEntryMapper.queryByCursor(advertiserId, cursorId, safeLimit);
    }

    public List<DailyStatement> getDailyStatements(long advertiserId, LocalDate statDate) {
        return outboxAndReconMapper.findStatements(advertiserId, statDate);
    }

    private static long parseRedisLong(String val) {
        if (val == null || val.isBlank()) {
            return 0L;
        }
        return Long.parseLong(val);
    }

    private static ReconDiff buildDiff(String batchNo, LocalDate bizDate, long advId, long campId,
                                       String type, long expected, long actual, String status, String detail) {
        ReconDiff d = new ReconDiff();
        d.setBatchNo(batchNo);
        d.setBizDate(bizDate);
        d.setAdvertiserId(advId);
        d.setCampaignId(campId);
        d.setDiffType(type);
        d.setExpectedMicros(expected);
        d.setActualMicros(actual);
        d.setDiffMicros(expected - actual);
        d.setRepairStatus(status);
        d.setDetail(detail);
        return d;
    }
}
