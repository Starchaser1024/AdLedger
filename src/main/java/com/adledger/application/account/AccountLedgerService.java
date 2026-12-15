package com.adledger.application.account;

import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.grant.GrantLotFefoService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.*;
import com.adledger.domain.entity.*;
import com.adledger.infrastructure.mapper.*;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;

@Service
public class AccountLedgerService {

    private static final Logger log = LoggerFactory.getLogger(AccountLedgerService.class);
    public static final long PLATFORM_BUCKET_SUB_ID_BASE = 1_000_000_000L;

    public record SettlementOutcome(
            boolean accepted,
            String code,
            long advertiserChargedMicros,
            long grantDeductedMicros,
            long cashDeductedMicros,
            long platformCompMicros
    ) {}

    private final TransactionTemplate txTemplate;
    private final AdvertiserMapper advertiserMapper;
    private final SubAccountMapper subAccountMapper;
    private final SubAccountBucketMapper bucketMapper;
    private final GrantLotMapper grantLotMapper;
    private final LedgerEntryMapper ledgerEntryMapper;
    private final AdCampaignMapper campaignMapper;
    private final BillingEventMapper billingEventMapper;
    private final OutboxAndReconMapper outboxMapper;
    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> refundBudgetScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> claimLeaseSettlementScript;
    private final CampaignStatusCache campaignStatusCache;
    private final AdLedgerMetrics metrics;

    public AccountLedgerService(TransactionTemplate txTemplate,
                                AdvertiserMapper advertiserMapper,
                                SubAccountMapper subAccountMapper,
                                SubAccountBucketMapper bucketMapper,
                                GrantLotMapper grantLotMapper,
                                LedgerEntryMapper ledgerEntryMapper,
                                AdCampaignMapper campaignMapper,
                                BillingEventMapper billingEventMapper,
                                OutboxAndReconMapper outboxMapper,
                                StringRedisTemplate redisTemplate,
                                @SuppressWarnings("rawtypes") DefaultRedisScript<List> refundBudgetScript,
                                @SuppressWarnings("rawtypes") DefaultRedisScript<List> claimLeaseSettlementScript,
                                CampaignStatusCache campaignStatusCache,
                                AdLedgerMetrics metrics) {
        this.txTemplate = txTemplate;
        this.advertiserMapper = advertiserMapper;
        this.subAccountMapper = subAccountMapper;
        this.bucketMapper = bucketMapper;
        this.grantLotMapper = grantLotMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.billingEventMapper = billingEventMapper;
        this.outboxMapper = outboxMapper;
        this.redisTemplate = redisTemplate;
        this.refundBudgetScript = refundBudgetScript;
        this.claimLeaseSettlementScript = claimLeaseSettlementScript;
        this.campaignStatusCache = campaignStatusCache;
        this.metrics = metrics;
    }

    public Advertiser createAdvertiser(String name, long dailyBudgetMicros) {
        Advertiser created = txTemplate.execute(status -> {
            Advertiser adv = new Advertiser();
            adv.setName(name);
            adv.setDailyBudgetMicros(dailyBudgetMicros);
            adv.setStatus("ACTIVE");
            advertiserMapper.insert(adv);

            for (AccountType type : List.of(AccountType.GRANT, AccountType.CASH, AccountType.FROZEN)) {
                SubAccount sub = new SubAccount();
                sub.setAdvertiserId(adv.getId());
                sub.setAccountType(type.name());
                sub.setAvailableMicros(0L);
                sub.setFrozenMicros(0L);
                sub.setLastSeqNo(0L);
                subAccountMapper.insert(sub);
            }
            return adv;
        });

        Objects.requireNonNull(created);
        redisTemplate.opsForValue().set(RedisKeyHelper.balKey(created.getId()), "0");
        redisTemplate.opsForValue().set(RedisKeyHelper.advCapKey(created.getId()), String.valueOf(dailyBudgetMicros));
        redisTemplate.opsForValue().set(RedisKeyHelper.advSpentKey(LocalDate.now(), created.getId()), "0");
        return created;
    }

    public boolean fundAccount(long advertiserId, AccountType targetType, String orderNo, long amountMicros, String remark) {
        if (amountMicros <= 0) {
            throw new IllegalArgumentException("amountMicros must be positive");
        }
        if (targetType != AccountType.CASH && targetType != AccountType.GRANT) {
            throw new IllegalArgumentException("Only CASH or GRANT can be directly funded");
        }
        BizType bizType = (targetType == AccountType.CASH) ? BizType.RECHARGE : BizType.GRANT_ISSUE;
        String entryNo = bizType.name() + ":" + orderNo;

        if (ledgerEntryMapper.findByEntryNo(entryNo) != null) {
            return false;
        }

        Boolean applied = Boolean.FALSE;
        try {
            applied = txTemplate.execute(status -> {
                if (ledgerEntryMapper.findByEntryNo(entryNo) != null) {
                    return false;
                }
                List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(advertiserId);
                SubAccount target = locked.stream()
                        .filter(s -> targetType.name().equals(s.getAccountType()))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException("SubAccount missing for advertiser " + advertiserId));

                long before = target.getAvailableMicros();
                long after = before + amountMicros;
                long nextSeq = target.getLastSeqNo() + 1;

                subAccountMapper.updateBalancesAndSeq(target.getId(), after, target.getFrozenMicros(), nextSeq);

                LedgerEntry entry = buildEntry(entryNo, advertiserId, target, bizType, orderNo,
                        LedgerDirection.CREDIT, amountMicros, before, after, nextSeq, remark);
                ledgerEntryMapper.insert(entry);

                OutboxEvent outbox = new OutboxEvent();
                outbox.setEventKey(entryNo);
                outbox.setTopic("ad-account-events");
                outbox.setShardingKey(String.valueOf(advertiserId));
                outbox.setPayload("{\"type\":\"" + bizType.name() + "\",\"advertiserId\":" + advertiserId + ",\"amountMicros\":" + amountMicros + "}");
                outbox.setStatus("SENT");
                outbox.setRetryCount(0);
                outboxMapper.insertOutbox(outbox);
                return true;
            });
        } catch (DuplicateKeyException dup) {
            return false;
        }

        if (Boolean.TRUE.equals(applied)) {
            redisTemplate.opsForValue().increment(RedisKeyHelper.balKey(advertiserId), amountMicros);
            wakeBalancePausedCampaignsCas(advertiserId);
            return true;
        }
        return false;
    }

    public boolean applyWithdrawFreeze(long advertiserId, String withdrawNo, long amountMicros) {
        if (amountMicros <= 0) {
            throw new IllegalArgumentException("amountMicros must be positive");
        }
        String debitEntryNo = "WITHDRAW_FREEZE_DEBIT:" + withdrawNo;
        if (ledgerEntryMapper.findByEntryNo(debitEntryNo) != null) {
            return false;
        }

        Boolean frozen = txTemplate.execute(status -> {
            if (ledgerEntryMapper.findByEntryNo(debitEntryNo) != null) {
                return false;
            }
            List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(advertiserId);
            SubAccount cash = findSub(locked, AccountType.CASH);
            SubAccount frozenAcc = findSub(locked, AccountType.FROZEN);

            if (cash.getAvailableMicros() < amountMicros) {
                throw new IllegalStateException("Insufficient CASH available balance for withdrawal");
            }

            long cashBefore = cash.getAvailableMicros();
            long cashAfter = cashBefore - amountMicros;
            long cashSeq = cash.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(cash.getId(), cashAfter, cash.getFrozenMicros(), cashSeq);

            long frzBefore = frozenAcc.getFrozenMicros();
            long frzAfter = frzBefore + amountMicros;
            long frzSeq = frozenAcc.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(frozenAcc.getId(), frozenAcc.getAvailableMicros(), frzAfter, frzSeq);

            ledgerEntryMapper.insert(buildEntry(debitEntryNo, advertiserId, cash, BizType.WITHDRAW_FREEZE,
                    withdrawNo, LedgerDirection.DEBIT, amountMicros, cashBefore, cashAfter, cashSeq, "Withdraw freeze from CASH"));
            ledgerEntryMapper.insert(buildEntry("WITHDRAW_FREEZE_CREDIT:" + withdrawNo, advertiserId, frozenAcc, BizType.WITHDRAW_FREEZE,
                    withdrawNo, LedgerDirection.CREDIT, amountMicros, frzBefore, frzAfter, frzSeq, "Withdraw hold in FROZEN"));
            return true;
        });

        if (Boolean.TRUE.equals(frozen)) {
            redisTemplate.opsForValue().decrement(RedisKeyHelper.balKey(advertiserId), amountMicros);
            return true;
        }
        return false;
    }

    public boolean settleWithdraw(long advertiserId, String withdrawNo, long amountMicros) {
        String settleEntryNo = "WITHDRAW_SETTLE:" + withdrawNo;
        if (ledgerEntryMapper.findByEntryNo(settleEntryNo) != null) {
            return false;
        }
        return Boolean.TRUE.equals(txTemplate.execute(status -> {
            if (ledgerEntryMapper.findByEntryNo(settleEntryNo) != null) {
                return false;
            }
            List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(advertiserId);
            SubAccount frozenAcc = findSub(locked, AccountType.FROZEN);
            if (frozenAcc.getFrozenMicros() < amountMicros) {
                throw new IllegalStateException("Insufficient FROZEN balance to settle withdrawal");
            }
            long before = frozenAcc.getFrozenMicros();
            long after = before - amountMicros;
            long seq = frozenAcc.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(frozenAcc.getId(), frozenAcc.getAvailableMicros(), after, seq);
            ledgerEntryMapper.insert(buildEntry(settleEntryNo, advertiserId, frozenAcc, BizType.WITHDRAW_SETTLE,
                    withdrawNo, LedgerDirection.DEBIT, amountMicros, before, after, seq, "Withdraw payout settled"));
            return true;
        }));
    }

    public boolean rejectWithdrawUnfreeze(long advertiserId, String withdrawNo, long amountMicros) {
        String unfreezeEntryNo = "WITHDRAW_UNFREEZE_CREDIT:" + withdrawNo;
        if (ledgerEntryMapper.findByEntryNo(unfreezeEntryNo) != null) {
            return false;
        }
        Boolean unfrozen = txTemplate.execute(status -> {
            if (ledgerEntryMapper.findByEntryNo(unfreezeEntryNo) != null) {
                return false;
            }
            List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(advertiserId);
            SubAccount cash = findSub(locked, AccountType.CASH);
            SubAccount frozenAcc = findSub(locked, AccountType.FROZEN);
            if (frozenAcc.getFrozenMicros() < amountMicros) {
                throw new IllegalStateException("Insufficient FROZEN balance to unfreeze");
            }
            long frzBefore = frozenAcc.getFrozenMicros();
            long frzAfter = frzBefore - amountMicros;
            long frzSeq = frozenAcc.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(frozenAcc.getId(), frozenAcc.getAvailableMicros(), frzAfter, frzSeq);

            long cashBefore = cash.getAvailableMicros();
            long cashAfter = cashBefore + amountMicros;
            long cashSeq = cash.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(cash.getId(), cashAfter, cash.getFrozenMicros(), cashSeq);

            ledgerEntryMapper.insert(buildEntry("WITHDRAW_UNFREEZE_DEBIT:" + withdrawNo, advertiserId, frozenAcc, BizType.WITHDRAW_UNFREEZE,
                    withdrawNo, LedgerDirection.DEBIT, amountMicros, frzBefore, frzAfter, frzSeq, "Withdraw rejected unfreeze"));
            ledgerEntryMapper.insert(buildEntry(unfreezeEntryNo, advertiserId, cash, BizType.WITHDRAW_UNFREEZE,
                    withdrawNo, LedgerDirection.CREDIT, amountMicros, cashBefore, cashAfter, cashSeq, "Withdraw returned to CASH"));
            return true;
        });

        if (Boolean.TRUE.equals(unfrozen)) {
            redisTemplate.opsForValue().increment(RedisKeyHelper.balKey(advertiserId), amountMicros);
            wakeBalancePausedCampaignsCas(advertiserId);
            return true;
        }
        return false;
    }

    /**
     * V1 Baseline: Synchronous MySQL pessimistic row-lock single-event deduction (unified with FEFO grant lots).
     */
    public SettlementOutcome settleSyncV1(BillingMessagePayload cmd) {
        return txTemplate.execute(status -> {
            if (billingEventMapper.findByEventId(cmd.eventId()) != null) {
                return new SettlementOutcome(true, "DUPLICATE", 0, 0, 0, 0);
            }
            AdCampaign camp = campaignMapper.findByIdForUpdate(cmd.campaignId());
            if (camp == null || !CampaignStatus.ACTIVE.name().equals(camp.getStatus())) {
                return new SettlementOutcome(false, camp == null ? "NOT_FOUND" : camp.getStatus(), 0, 0, 0, 0);
            }
            Advertiser adv = advertiserMapper.findByIdForUpdate(cmd.advertiserId());
            List<SubAccount> locked = subAccountMapper.lockAdvertiserAndPlatformOrdered(cmd.advertiserId());
            SubAccount grant = findSub(locked, AccountType.GRANT);
            SubAccount cash = findSub(locked, AccountType.CASH);
            SubAccount platRev = findPlatformSub(locked, AccountType.PLATFORM_REVENUE);

            long campSpent = billingEventMapper.sumSettledChargeByCampaignAndDate(cmd.campaignId(), cmd.bizDate());
            long advSpent = billingEventMapper.sumSettledChargeByAdvertiserAndDate(cmd.advertiserId(), cmd.bizDate());

            if (campSpent + cmd.rawCostMicros() > camp.getDailyBudgetMicros()
                    || advSpent + cmd.rawCostMicros() > adv.getDailyBudgetMicros()) {
                campaignMapper.transitionStatusCas(camp.getId(), CampaignStatus.ACTIVE.name(), CampaignStatus.PAUSED_DAILY_BUDGET.name());
                return new SettlementOutcome(false, CampaignStatus.PAUSED_DAILY_BUDGET.name(), 0, 0, 0, 0);
            }

            long totalAvail = grant.getAvailableMicros() + cash.getAvailableMicros();
            if (totalAvail < cmd.rawCostMicros()) {
                campaignMapper.transitionStatusCas(camp.getId(), CampaignStatus.ACTIVE.name(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                return new SettlementOutcome(false, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name(), 0, 0, 0, 0);
            }

            long grantDeduct = Math.min(grant.getAvailableMicros(), cmd.rawCostMicros());
            long cashDeduct = cmd.rawCostMicros() - grantDeduct;
            String lotSlices = null;

            List<LedgerEntry> entries = new ArrayList<>(3);
            if (grantDeduct > 0) {
                List<GrantLot> activeLots = grantLotMapper.lockActiveLotsFefo(cmd.advertiserId(), LocalDateTime.now());
                if (!activeLots.isEmpty()) {
                    Map<Long, GrantLot> dirtyLots = new LinkedHashMap<>();
                    lotSlices = GrantLotFefoService.allocateFromLockedLotsInMemory(activeLots, grantDeduct, dirtyLots);
                    for (GrantLot dl : dirtyLots.values()) {
                        grantLotMapper.updateRemainingAndStatus(dl.getId(), dl.getRemainingMicros(), dl.getStatus());
                    }
                }
                long before = grant.getAvailableMicros();
                long after = before - grantDeduct;
                long seq = grant.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(grant.getId(), after, grant.getFrozenMicros(), seq);
                entries.add(buildEntry("DEDUCT_GRANT:" + cmd.eventId(), cmd.advertiserId(), grant, BizType.AD_DEDUCT,
                        cmd.eventId(), LedgerDirection.DEBIT, grantDeduct, before, after, seq, "V1 sync GRANT deduct"));
            }
            if (cashDeduct > 0) {
                long before = cash.getAvailableMicros();
                long after = before - cashDeduct;
                long seq = cash.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(cash.getId(), after, cash.getFrozenMicros(), seq);
                entries.add(buildEntry("DEDUCT_CASH:" + cmd.eventId(), cmd.advertiserId(), cash, BizType.AD_DEDUCT,
                        cmd.eventId(), LedgerDirection.DEBIT, cashDeduct, before, after, seq, "V1 sync CASH deduct"));
            }

            long revBefore = platRev.getAvailableMicros();
            long revAfter = revBefore + cmd.rawCostMicros();
            long revSeq = platRev.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(platRev.getId(), revAfter, platRev.getFrozenMicros(), revSeq);
            entries.add(buildEntry("PLAT_REV:" + cmd.eventId(), 0L, platRev, BizType.AD_DEDUCT,
                    cmd.eventId(), LedgerDirection.CREDIT, cmd.rawCostMicros(), revBefore, revAfter, revSeq, "V1 platform revenue"));

            ledgerEntryMapper.batchInsert(entries);

            BillingEvent ev = new BillingEvent();
            ev.setEventId(cmd.eventId());
            ev.setAdvertiserId(cmd.advertiserId());
            ev.setCampaignId(cmd.campaignId());
            ev.setBizDate(cmd.bizDate());
            ev.setEventType(cmd.eventType());
            ev.setRawCostMicros(cmd.rawCostMicros());
            ev.setAdvertiserChargedMicros(cmd.rawCostMicros());
            ev.setGrantDeductedMicros(grantDeduct);
            ev.setCashDeductedMicros(cashDeduct);
            ev.setPlatformCompMicros(0L);
            ev.setStatus(BillingEventStatus.SETTLED.name());
            ev.setGrantLotSlices(lotSlices);
            ev.setDeductToken(cmd.deductToken());
            billingEventMapper.insert(ev);

            metrics.recordMicroBatchFlush(1, cmd.rawCostMicros(), 0L);
            return new SettlementOutcome(true, "SETTLED", cmd.rawCostMicros(), grantDeduct, cashDeduct, 0L);
        });
    }

    public void settleAsyncPartitionBatch(List<BillingMessagePayload> partitionBatch) {
        int slot = (partitionBatch != null && !partitionBatch.isEmpty())
                ? (int) (Math.abs(partitionBatch.getFirst().advertiserId()) & 7L)
                : 0;
        settleAsyncPartitionBatch(slot, partitionBatch);
    }

    /**
     * Partition-Level Multi-Tenant Group-Commit Settlement (AdLedger v4.0 Unified Mainline):
     * - Stripes PLATFORM_REVENUE & PLATFORM_COMPENSATION across 8 physical buckets (bucketIdx = kafkaPartition & 7)
     *   so all 8 Kafka partition consumers commit concurrently with ZERO global platform row-lock contention!
     * - Atomically consumes expiring `grant_lot` vouchers in strict FEFO order within the group-commit transaction!
     * - Atomically marks CANCELLED_TOMBSTONE rows via CAS so Redis pre-deduction rolls back at most once!
     */
    public void settleAsyncPartitionBatch(int partitionSlot, List<BillingMessagePayload> partitionBatch) {
        if (partitionBatch == null || partitionBatch.isEmpty()) {
            return;
        }
        int bucketIdx = partitionSlot & 7;

        record LeaseClaimGroupKey(LocalDate bizDate, long advId, long campId, String nodeId, long leaseEpoch) {}
        Map<LeaseClaimGroupKey, List<BillingMessagePayload>> leaseGroups = new LinkedHashMap<>();
        for (BillingMessagePayload item : partitionBatch) {
            if (item.nodeId() != null && !item.nodeId().isBlank() && item.leaseEpoch() > 0) {
                leaseGroups.computeIfAbsent(
                        new LeaseClaimGroupKey(item.bizDate(), item.advertiserId(), item.campaignId(), item.nodeId(), item.leaseEpoch()),
                        k -> new ArrayList<>()
                ).add(item);
            }
        }

        Set<LeaseClaimGroupKey> fencedGroups = new HashSet<>();
        for (Map.Entry<LeaseClaimGroupKey, List<BillingMessagePayload>> ge : leaseGroups.entrySet()) {
            LeaseClaimGroupKey gk = ge.getKey();
            List<BillingMessagePayload> groupItems = ge.getValue();
            String member = gk.advId() + ":" + gk.campId() + ":" + gk.nodeId();
            Object[] luaArgs = new Object[4 + groupItems.size() * 2];
            luaArgs[0] = gk.nodeId();
            luaArgs[1] = String.valueOf(gk.leaseEpoch());
            luaArgs[2] = member;
            luaArgs[3] = "172800";
            int idx = 4;
            for (BillingMessagePayload gi : groupItems) {
                luaArgs[idx++] = gi.eventId();
                luaArgs[idx++] = String.valueOf(gi.rawCostMicros());
            }
            @SuppressWarnings("unchecked")
            List<Object> claimRes = redisTemplate.execute(
                    claimLeaseSettlementScript,
                    List.of(
                            RedisKeyHelper.leaseHoldKey(gk.bizDate(), gk.advId(), gk.campId()),
                            RedisKeyHelper.leaseFencedKey(gk.bizDate(), gk.advId(), gk.campId(), gk.nodeId()),
                            RedisKeyHelper.leaseExpKey(gk.bizDate(), gk.advId()),
                            RedisKeyHelper.leaseClaimedKey(gk.bizDate(), gk.advId())
                    ),
                    luaArgs
            );
            if (claimRes != null && !claimRes.isEmpty() && ((Number) claimRes.get(0)).longValue() < 0) {
                fencedGroups.add(gk);
                log.warn("Batched Atomic Lease Claim fenced {} split-brain event(s) from stale node {} (epoch={} <= fenced={})",
                        groupItems.size(), gk.nodeId(), gk.leaseEpoch(), claimRes.get(1));
            } else if (claimRes != null && claimRes.size() >= 3 && ((Number) claimRes.get(2)).longValue() == 1L) {
                redisTemplate.opsForZSet().remove(RedisKeyHelper.globalLeaseWakeupKey(gk.bizDate()), member);
            }
        }

        List<BillingMessagePayload> unfencedBatch = new ArrayList<>(partitionBatch.size());
        for (BillingMessagePayload item : partitionBatch) {
            if (item.nodeId() != null && !item.nodeId().isBlank() && item.leaseEpoch() > 0) {
                LeaseClaimGroupKey gk = new LeaseClaimGroupKey(
                        item.bizDate(), item.advertiserId(), item.campaignId(), item.nodeId(), item.leaseEpoch());
                if (fencedGroups.contains(gk)) {
                    metrics.recordFencedSplitBrainDrop();
                    continue;
                }
            }
            unfencedBatch.add(item);
        }
        if (unfencedBatch.isEmpty()) {
            return;
        }

        List<BillingMessagePayload> tombstoneRollbacks = new ArrayList<>();
        List<BillingMessagePayload> crossNodeDuplicateRollbacks = new ArrayList<>();
        Map<Long, Long> advPostCommitCompAdjust = new HashMap<>();
        Map<String, Long> campOvershootMap = new HashMap<>();
        Map<Long, Set<Long>> exhaustedBudgetCampsByAdv = new LinkedHashMap<>();
        Set<Long> balanceExhaustedAdvertisers = new LinkedHashSet<>();

        txTemplate.executeWithoutResult(status -> {
            List<String> eventIds = unfencedBatch.stream().map(BillingMessagePayload::eventId).distinct().toList();
            List<BillingEvent> existing = billingEventMapper.findByEventIdsForUpdate(eventIds);
            Map<String, BillingEvent> existingMap = new HashMap<>(existing.size() * 2);
            for (BillingEvent e : existing) {
                existingMap.put(e.getEventId(), e);
            }

            List<BillingMessagePayload> toProcess = new ArrayList<>(unfencedBatch.size());
            Map<String, String> seenWinningTokenInBatch = new HashMap<>(unfencedBatch.size() * 2);
            for (BillingMessagePayload item : unfencedBatch) {
                BillingEvent prev = existingMap.get(item.eventId());
                if (prev != null) {
                    if (BillingEventStatus.CANCELLED_TOMBSTONE.name().equals(prev.getStatus()) && item.redisPreDeducted()) {
                        if (billingEventMapper.markTombstoneRedisRolledBack(prev.getEventId()) > 0) {
                            tombstoneRollbacks.add(item);
                        }
                    } else if (item.redisPreDeducted()
                            && item.deductToken() != null
                            && prev.getDeductToken() != null
                            && !item.deductToken().equals(prev.getDeductToken())) {
                        // Cross-Node Failover Duplicate Pre-Deduction: peer node already settled this eventId under a different deductToken!
                        crossNodeDuplicateRollbacks.add(item);
                    }
                    continue;
                }
                String firstToken = seenWinningTokenInBatch.putIfAbsent(
                        item.eventId(), item.deductToken() != null ? item.deductToken() : "");
                if (firstToken != null) {
                    if (item.redisPreDeducted() && item.deductToken() != null && !item.deductToken().equals(firstToken)) {
                        crossNodeDuplicateRollbacks.add(item);
                    }
                    continue;
                }
                toProcess.add(item);
            }
            if (toProcess.isEmpty()) {
                return;
            }

            List<Long> distinctAdvIds = toProcess.stream().map(BillingMessagePayload::advertiserId).distinct().sorted().toList();
            List<Long> distinctCampIds = toProcess.stream().map(BillingMessagePayload::campaignId).distinct().toList();
            List<LocalDate> distinctDates = toProcess.stream().map(BillingMessagePayload::bizDate).distinct().toList();

            Map<Long, Advertiser> advMap = new HashMap<>(distinctAdvIds.size() * 2);
            for (Advertiser a : advertiserMapper.findByIds(distinctAdvIds)) {
                advMap.put(a.getId(), a);
            }
            Map<Long, AdCampaign> campMap = new HashMap<>(distinctCampIds.size() * 2);
            for (AdCampaign c : campaignMapper.findByIds(distinctCampIds)) {
                campMap.put(c.getId(), c);
            }

            Map<String, Long> campSpentCache = new HashMap<>(distinctCampIds.size() * 2);
            for (BillingEventMapper.IdSpentAgg agg : billingEventMapper.sumSettledChargeByCampaignsAndDates(distinctCampIds, distinctDates)) {
                campSpentCache.put(agg.id() + ":" + agg.bizDate(), agg.totalCharged());
            }
            Map<String, Long> advSpentCache = new HashMap<>(distinctAdvIds.size() * 2);
            for (BillingEventMapper.IdSpentAgg agg : billingEventMapper.sumSettledChargeByAdvertisersAndDates(distinctAdvIds, distinctDates)) {
                advSpentCache.put(agg.id() + ":" + agg.bizDate(), agg.totalCharged());
            }

            // Lock ONLY touched tenant sub-accounts (ordered by advertiser_id ASC, id ASC) + THIS partition's dedicated platform buckets!
            List<SubAccount> lockedTenantSubs = subAccountMapper.lockMultiAdvertisersOrderedOnly(distinctAdvIds);
            Map<Long, SubAccount> grantByAdv = new HashMap<>(distinctAdvIds.size() * 2);
            Map<Long, SubAccount> cashByAdv = new HashMap<>(distinctAdvIds.size() * 2);
            List<Long> advsWithGrantBalance = new ArrayList<>();
            for (SubAccount s : lockedTenantSubs) {
                if (AccountType.GRANT.name().equals(s.getAccountType())) {
                    grantByAdv.put(s.getAdvertiserId(), s);
                    if (s.getAvailableMicros() > 0) {
                        advsWithGrantBalance.add(s.getAdvertiserId());
                    }
                } else if (AccountType.CASH.name().equals(s.getAccountType())) {
                    cashByAdv.put(s.getAdvertiserId(), s);
                }
            }

            Map<Long, List<GrantLot>> activeLotsByAdv = new HashMap<>();
            if (!advsWithGrantBalance.isEmpty()) {
                for (GrantLot lot : grantLotMapper.lockActiveLotsByAdvertisersFefo(advsWithGrantBalance, LocalDateTime.now())) {
                    activeLotsByAdv.computeIfAbsent(lot.getAdvertiserId(), k -> new ArrayList<>()).add(lot);
                }
            }
            Map<Long, GrantLot> dirtyGrantLots = new LinkedHashMap<>();

            List<SubAccountBucket> platBuckets = lockOrInitPlatformBuckets(bucketIdx);
            SubAccountBucket platRevBucket = findBucketByType(platBuckets, AccountType.PLATFORM_REVENUE);
            SubAccountBucket platCompBucket = findBucketByType(platBuckets, AccountType.PLATFORM_COMPENSATION);

            Map<Long, List<BillingMessagePayload>> byAdv = new LinkedHashMap<>();
            for (BillingMessagePayload cmd : toProcess) {
                byAdv.computeIfAbsent(cmd.advertiserId(), k -> new ArrayList<>()).add(cmd);
            }

            List<BillingEvent> eventsToInsert = new ArrayList<>(toProcess.size());
            List<SubAccount> touchedSubs = new ArrayList<>(byAdv.size() * 2);
            List<LedgerEntry> ledgerEntries = new ArrayList<>(byAdv.size() * 2 + 2);
            long partitionTotalRevenue = 0L;
            long partitionTotalComp = 0L;

            for (Map.Entry<Long, List<BillingMessagePayload>> entry : byAdv.entrySet()) {
                long advertiserId = entry.getKey();
                List<BillingMessagePayload> advEvents = entry.getValue();
                Advertiser adv = advMap.get(advertiserId);
                SubAccount grant = grantByAdv.get(advertiserId);
                SubAccount cash = cashByAdv.get(advertiserId);
                if (adv == null || grant == null || cash == null) {
                    continue;
                }

                long grantAvail = grant.getAvailableMicros();
                long cashAvail = cash.getAvailableMicros();
                long advGrantDeduct = 0L;
                long advCashDeduct = 0L;
                List<GrantLot> advLots = activeLotsByAdv.get(advertiserId);

                for (BillingMessagePayload cmd : advEvents) {
                    AdCampaign camp = campMap.get(cmd.campaignId());
                    if (camp == null) {
                        continue;
                    }
                    String campDateKey = cmd.campaignId() + ":" + cmd.bizDate();
                    String advDateKey = advertiserId + ":" + cmd.bizDate();
                    long campSpent = campSpentCache.getOrDefault(campDateKey, 0L);
                    long advSpent = advSpentCache.getOrDefault(advDateKey, 0L);

                    long remCampBudget = Math.max(0L, camp.getDailyBudgetMicros() - campSpent);
                    long remAdvBudget = Math.max(0L, adv.getDailyBudgetMicros() - advSpent);
                    long maxBudgetAllowed = Math.min(remCampBudget, remAdvBudget);
                    long maxBalanceAllowed = Math.max(0L, grantAvail + cashAvail);

                    long advCharge = Math.min(cmd.rawCostMicros(), Math.min(maxBudgetAllowed, maxBalanceAllowed));
                    long compMicros = cmd.rawCostMicros() - advCharge;

                    long gDeduct = Math.min(grantAvail, advCharge);
                    long cDeduct = advCharge - gDeduct;
                    String lotSlices = GrantLotFefoService.allocateFromLockedLotsInMemory(advLots, gDeduct, dirtyGrantLots);

                    grantAvail -= gDeduct;
                    cashAvail -= cDeduct;
                    advGrantDeduct += gDeduct;
                    advCashDeduct += cDeduct;
                    partitionTotalRevenue += advCharge;
                    partitionTotalComp += compMicros;

                    long newCampSpent = campSpent + advCharge;
                    long newAdvSpent = advSpent + advCharge;
                    campSpentCache.put(campDateKey, newCampSpent);
                    advSpentCache.put(advDateKey, newAdvSpent);

                    if (newCampSpent >= camp.getDailyBudgetMicros() || newAdvSpent >= adv.getDailyBudgetMicros()) {
                        exhaustedBudgetCampsByAdv.computeIfAbsent(advertiserId, k -> new LinkedHashSet<>()).add(camp.getId());
                    }
                    if (grantAvail + cashAvail <= 0) {
                        balanceExhaustedAdvertisers.add(advertiserId);
                    }
                    if (compMicros > 0 && cmd.redisPreDeducted()) {
                        advPostCommitCompAdjust.merge(advertiserId, compMicros, Long::sum);
                        campOvershootMap.merge(advertiserId + ":" + cmd.campaignId() + ":" + cmd.bizDate(), compMicros, Long::sum);
                    }

                    BillingEvent ev = new BillingEvent();
                    ev.setEventId(cmd.eventId());
                    ev.setAdvertiserId(advertiserId);
                    ev.setCampaignId(cmd.campaignId());
                    ev.setBizDate(cmd.bizDate());
                    ev.setEventType(cmd.eventType());
                    ev.setRawCostMicros(cmd.rawCostMicros());
                    ev.setAdvertiserChargedMicros(advCharge);
                    ev.setGrantDeductedMicros(gDeduct);
                    ev.setCashDeductedMicros(cDeduct);
                    ev.setPlatformCompMicros(compMicros);
                    ev.setStatus(BillingEventStatus.SETTLED.name());
                    ev.setGrantLotSlices(lotSlices);
                    ev.setDeductToken(cmd.deductToken());
                    eventsToInsert.add(ev);
                }

                String advBatchRef = advEvents.getFirst().eventId();
                if (advGrantDeduct > 0) {
                    long before = grant.getAvailableMicros();
                    long after = before - advGrantDeduct;
                    long seq = grant.getLastSeqNo() + 1;
                    grant.setAvailableMicros(after);
                    grant.setLastSeqNo(seq);
                    touchedSubs.add(grant);
                    ledgerEntries.add(buildEntry("MB_GRANT:" + advBatchRef, advertiserId, grant, BizType.AD_DEDUCT,
                            advBatchRef, LedgerDirection.DEBIT, advGrantDeduct, before, after, seq,
                            "Partition group-commit GRANT deduction"));
                }
                if (advCashDeduct > 0) {
                    long before = cash.getAvailableMicros();
                    long after = before - advCashDeduct;
                    long seq = cash.getLastSeqNo() + 1;
                    cash.setAvailableMicros(after);
                    cash.setLastSeqNo(seq);
                    touchedSubs.add(cash);
                    ledgerEntries.add(buildEntry("MB_CASH:" + advBatchRef, advertiserId, cash, BizType.AD_DEDUCT,
                            advBatchRef, LedgerDirection.DEBIT, advCashDeduct, before, after, seq,
                            "Partition group-commit CASH deduction"));
                }
            }

            if (eventsToInsert.isEmpty()) {
                return;
            }

            for (GrantLot dl : dirtyGrantLots.values()) {
                grantLotMapper.updateRemainingAndStatus(dl.getId(), dl.getRemainingMicros(), dl.getStatus());
            }

            String partitionRef = eventsToInsert.getFirst().getEventId();
            if (partitionTotalRevenue > 0) {
                long before = platRevBucket.getAvailableMicros();
                long after = before + partitionTotalRevenue;
                long seq = platRevBucket.getLastSeqNo() + 1;
                bucketMapper.updateAvailableAndSeq(platRevBucket.getId(), after, seq);
                ledgerEntries.add(buildBucketEntry("MB_REV_B" + bucketIdx + ":" + partitionRef, platRevBucket,
                        BizType.AD_DEDUCT, partitionRef, LedgerDirection.CREDIT, partitionTotalRevenue, before, after, seq,
                        "Partition-" + bucketIdx + " group-commit (" + eventsToInsert.size() + " events) platform revenue"));
            }
            if (partitionTotalComp > 0) {
                long before = platCompBucket.getAvailableMicros();
                long after = before + partitionTotalComp;
                long seq = platCompBucket.getLastSeqNo() + 1;
                bucketMapper.updateAvailableAndSeq(platCompBucket.getId(), after, seq);
                ledgerEntries.add(buildBucketEntry("MB_COMP_B" + bucketIdx + ":" + partitionRef, platCompBucket,
                        BizType.OVERDELIVERY_COMP, partitionRef, LedgerDirection.DEBIT, partitionTotalComp, before, after, seq,
                        "Partition-" + bucketIdx + " over-delivery platform compensation"));
            }

            billingEventMapper.batchInsert(eventsToInsert);
            if (!touchedSubs.isEmpty()) {
                subAccountMapper.batchUpdateBalancesAndSeq(touchedSubs);
            }
            if (!ledgerEntries.isEmpty()) {
                ledgerEntryMapper.batchInsert(ledgerEntries);
            }

            for (Set<Long> campIds : exhaustedBudgetCampsByAdv.values()) {
                for (Long campId : campIds) {
                    campaignMapper.transitionStatusCas(campId, CampaignStatus.ACTIVE.name(), CampaignStatus.PAUSED_DAILY_BUDGET.name());
                }
            }
            for (Long advId : balanceExhaustedAdvertisers) {
                for (AdCampaign camp : campaignMapper.findByAdvertiserId(advId)) {
                    campaignMapper.transitionStatusCas(camp.getId(), CampaignStatus.ACTIVE.name(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                }
            }

            metrics.recordMicroBatchFlush(eventsToInsert.size(), partitionTotalRevenue, partitionTotalComp);
        });

        for (BillingMessagePayload rb : tombstoneRollbacks) {
            boolean sameDay = rb.bizDate().equals(LocalDate.now());
            redisTemplate.execute(
                    refundBudgetScript,
                    List.of(
                            RedisKeyHelper.balKey(rb.advertiserId()),
                            RedisKeyHelper.advSpentKey(rb.bizDate(), rb.advertiserId()),
                            RedisKeyHelper.campSpentKey(rb.bizDate(), rb.advertiserId(), rb.campaignId()),
                            RedisKeyHelper.campCapKey(rb.advertiserId(), rb.campaignId()),
                            RedisKeyHelper.campStatusKey(rb.advertiserId(), rb.campaignId())
                    ),
                    String.valueOf(rb.rawCostMicros()),
                    sameDay ? "1" : "0"
            );
        }

        for (BillingMessagePayload dup : crossNodeDuplicateRollbacks) {
            String guardKey = RedisKeyHelper.dupPreDeductRefundKey(dup.advertiserId(), dup.eventId(), dup.deductToken());
            Boolean firstRefund = redisTemplate.opsForValue().setIfAbsent(guardKey, "1", Duration.ofHours(48));
            if (Boolean.TRUE.equals(firstRefund)) {
                boolean sameDay = dup.bizDate().equals(LocalDate.now());
                redisTemplate.execute(
                        refundBudgetScript,
                        List.of(
                                RedisKeyHelper.balKey(dup.advertiserId()),
                                RedisKeyHelper.advSpentKey(dup.bizDate(), dup.advertiserId()),
                                RedisKeyHelper.campSpentKey(dup.bizDate(), dup.advertiserId(), dup.campaignId()),
                                RedisKeyHelper.campCapKey(dup.advertiserId(), dup.campaignId()),
                                RedisKeyHelper.campStatusKey(dup.advertiserId(), dup.campaignId())
                        ),
                        String.valueOf(dup.rawCostMicros()),
                        sameDay ? "1" : "0"
                );
            }
        }

        for (Map.Entry<Long, Long> e : advPostCommitCompAdjust.entrySet()) {
            if (e.getValue() > 0) {
                redisTemplate.opsForValue().increment(RedisKeyHelper.balKey(e.getKey()), e.getValue());
            }
        }
        for (Map.Entry<String, Long> e : campOvershootMap.entrySet()) {
            String[] parts = e.getKey().split(":", 3);
            long advId = Long.parseLong(parts[0]);
            long campId = Long.parseLong(parts[1]);
            LocalDate d = LocalDate.parse(parts[2]);
            redisTemplate.opsForValue().decrement(RedisKeyHelper.advSpentKey(d, advId), e.getValue());
            redisTemplate.opsForValue().decrement(RedisKeyHelper.campSpentKey(d, advId, campId), e.getValue());
        }

        for (Map.Entry<Long, Set<Long>> e : exhaustedBudgetCampsByAdv.entrySet()) {
            long advId = e.getKey();
            for (Long campId : e.getValue()) {
                AdCampaign c = campaignMapper.findById(campId);
                if (c != null && CampaignStatus.PAUSED_DAILY_BUDGET.name().equals(c.getStatus())) {
                    redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(advId, campId), CampaignStatus.PAUSED_DAILY_BUDGET.name());
                    campaignStatusCache.publishInvalidate(campId);
                }
            }
        }
        for (Long advId : balanceExhaustedAdvertisers) {
            for (AdCampaign camp : campaignMapper.findByAdvertiserId(advId)) {
                if (CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name().equals(camp.getStatus())) {
                    redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(advId, camp.getId()), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                    campaignStatusCache.publishInvalidate(camp.getId());
                }
            }
        }
    }

    /**
     * Single-Advertiser Micro-Batch Settlement (used by V2 single-consumer and targeted unit tests).
     */
    public void settleAsyncMicroBatchForAdvertiser(long advertiserId, List<BillingMessagePayload> batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        settleAsyncPartitionBatch((int) (Math.abs(advertiserId) & 7L), batch);
    }

    /**
     * Strict CAS campaign auto-wakeup after recharge / unfreeze / grant issuance:
     * Only transitions PAUSED_INSUFFICIENT_BALANCE -> ACTIVE; never touches PAUSED_MANUAL or DRAFT!
     */
    public void wakeBalancePausedCampaignsCas(long advertiserId) {
        LocalDate today = LocalDate.now();
        Advertiser adv = advertiserMapper.findById(advertiserId);
        if (adv == null) {
            return;
        }
        long advSpent = billingEventMapper.sumSettledChargeByAdvertiserAndDate(advertiserId, today);
        if (advSpent >= adv.getDailyBudgetMicros()) {
            return;
        }
        for (AdCampaign camp : campaignMapper.findByAdvertiserId(advertiserId)) {
            if (CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name().equals(camp.getStatus())) {
                long campSpent = billingEventMapper.sumSettledChargeByCampaignAndDate(camp.getId(), today);
                if (campSpent < camp.getDailyBudgetMicros()) {
                    int transitioned = campaignMapper.transitionStatusCas(
                            camp.getId(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name(), CampaignStatus.ACTIVE.name());
                    if (transitioned > 0) {
                        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(advertiserId, camp.getId()), CampaignStatus.ACTIVE.name());
                        campaignStatusCache.publishInvalidate(camp.getId());
                    }
                }
            }
        }
    }

    private List<SubAccountBucket> lockOrInitPlatformBuckets(int bucketIdx) {
        List<SubAccountBucket> buckets = bucketMapper.lockPlatformBucketsForSlot(bucketIdx);
        if (buckets.size() < 2) {
            bucketMapper.ensurePlatformBucket(AccountType.PLATFORM_REVENUE.name(), bucketIdx);
            bucketMapper.ensurePlatformBucket(AccountType.PLATFORM_COMPENSATION.name(), bucketIdx);
            buckets = bucketMapper.lockPlatformBucketsForSlot(bucketIdx);
        }
        return buckets;
    }

    public static SubAccountBucket findBucketByType(List<SubAccountBucket> list, AccountType type) {
        return list.stream()
                .filter(b -> type.name().equals(b.getAccountType()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Missing platform bucket " + type));
    }

    public static SubAccount findSub(List<SubAccount> list, AccountType type) {
        return list.stream()
                .filter(s -> s.getAdvertiserId() != 0 && type.name().equals(s.getAccountType()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Missing sub-account " + type));
    }

    public static SubAccount findPlatformSub(List<SubAccount> list, AccountType type) {
        return list.stream()
                .filter(s -> s.getAdvertiserId() == 0 && type.name().equals(s.getAccountType()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Missing platform sub-account " + type));
    }

    public static LedgerEntry buildEntry(String entryNo, long advId, SubAccount sub, BizType bizType,
                                         String refId, LedgerDirection dir, long amount,
                                         long before, long after, long seq, String remark) {
        LedgerEntry e = new LedgerEntry();
        e.setEntryNo(entryNo);
        e.setAdvertiserId(advId);
        e.setSubAccountId(sub.getId());
        e.setAccountType(sub.getAccountType());
        e.setBizType(bizType.name());
        e.setRefId(refId);
        e.setDirection(dir.name());
        e.setAmountMicros(amount);
        e.setBeforeMicros(before);
        e.setAfterMicros(after);
        e.setSeqNo(seq);
        e.setRemark(remark);
        return e;
    }

    public static LedgerEntry buildBucketEntry(String entryNo, SubAccountBucket bucket, BizType bizType,
                                               String refId, LedgerDirection dir, long amount,
                                               long before, long after, long seq, String remark) {
        LedgerEntry e = new LedgerEntry();
        e.setEntryNo(entryNo);
        e.setAdvertiserId(0L);
        e.setSubAccountId(PLATFORM_BUCKET_SUB_ID_BASE + bucket.getId());
        e.setAccountType(bucket.getAccountType());
        e.setBizType(bizType.name());
        e.setRefId(refId);
        e.setDirection(dir.name());
        e.setAmountMicros(amount);
        e.setBeforeMicros(before);
        e.setAfterMicros(after);
        e.setSeqNo(seq);
        e.setRemark(remark);
        return e;
    }
}
