package com.adledger.application.refund;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.grant.GrantLotFefoService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingEventStatus;
import com.adledger.domain.BizType;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.LedgerDirection;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.GrantLot;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.SubAccount;
import com.adledger.domain.entity.SubAccountBucket;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.GrantLotMapper;
import com.adledger.infrastructure.mapper.LedgerEntryMapper;
import com.adledger.infrastructure.mapper.SubAccountBucketMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class AntiFraudRefundService {

    public record RefundOutcome(
            String status,
            long refundedGrantMicros,
            long refundedCashMicros,
            boolean dailyBudgetReplenished
    ) {}

    private final TransactionTemplate txTemplate;
    private final BillingEventMapper billingEventMapper;
    private final SubAccountMapper subAccountMapper;
    private final SubAccountBucketMapper bucketMapper;
    private final GrantLotMapper grantLotMapper;
    private final LedgerEntryMapper ledgerEntryMapper;
    private final AdCampaignMapper campaignMapper;
    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> refundBudgetScript;
    private final CampaignStatusCache statusCache;
    private final AdLedgerMetrics metrics;

    public AntiFraudRefundService(TransactionTemplate txTemplate,
                                  BillingEventMapper billingEventMapper,
                                  SubAccountMapper subAccountMapper,
                                  SubAccountBucketMapper bucketMapper,
                                  GrantLotMapper grantLotMapper,
                                  LedgerEntryMapper ledgerEntryMapper,
                                  AdCampaignMapper campaignMapper,
                                  StringRedisTemplate redisTemplate,
                                  @SuppressWarnings("rawtypes") DefaultRedisScript<List> refundBudgetScript,
                                  CampaignStatusCache statusCache,
                                  AdLedgerMetrics metrics) {
        this.txTemplate = txTemplate;
        this.billingEventMapper = billingEventMapper;
        this.subAccountMapper = subAccountMapper;
        this.bucketMapper = bucketMapper;
        this.grantLotMapper = grantLotMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.redisTemplate = redisTemplate;
        this.refundBudgetScript = refundBudgetScript;
        this.statusCache = statusCache;
        this.metrics = metrics;
    }

    /**
     * Anti-fraud asynchronous reversal (v4.0 Unified Double-Entry + FEFO Grant-Lot Proportional Restoration):
     * 1. Out-of-order protection: writes CANCELLED_TOMBSTONE if anti-fraud signal arrives ahead of async Kafka settlement
     * 2. Proportional original-route red-ink reversal: refunds GRANT to GRANT (and exact original grant_lot rows!) and CASH to CASH
     *    - If an original grant_lot already expired before a delayed cross-day reversal, immediately books GRANT_EXPIRE write-off
     *      so expired vouchers cannot be resurrected while keeping double-entry & grant_lot conservation 100% intact
     * 3. Same-day vs Cross-day budget policy + strict CAS campaign state wakeup (never resurrects PAUSED_MANUAL)
     */
    @SuppressWarnings("unchecked")
    public RefundOutcome reverseFraudEvent(String eventId, long advertiserId, long campaignId,
                                           LocalDate eventBizDate, String reason, LocalDate judgeDate) {
        LocalDate effectiveEventDate = (eventBizDate != null) ? eventBizDate : LocalDate.now();
        LocalDate effectiveJudgeDate = (judgeDate != null) ? judgeDate : LocalDate.now();
        LocalDateTime reversalCheckTime = effectiveJudgeDate.atTime(LocalDateTime.now().toLocalTime());

        final long[] netRestoredGrant = new long[]{0L};
        final long[] refundedCash = new long[]{0L};
        final long[] grossTotalRefund = new long[]{0L};
        final LocalDate[] actualEventDate = new LocalDate[]{effectiveEventDate};
        final long[] actualAdvId = new long[]{advertiserId};
        final long[] actualCampId = new long[]{campaignId};

        String txResult = txTemplate.execute(status -> {
            BillingEvent ev = billingEventMapper.findByEventIdForUpdate(eventId);
            if (ev == null) {
                try {
                    BillingEvent tombstone = new BillingEvent();
                    tombstone.setEventId(eventId);
                    tombstone.setAdvertiserId(advertiserId);
                    tombstone.setCampaignId(campaignId);
                    tombstone.setBizDate(effectiveEventDate);
                    tombstone.setEventType("CLICK");
                    tombstone.setRawCostMicros(0L);
                    tombstone.setAdvertiserChargedMicros(0L);
                    tombstone.setGrantDeductedMicros(0L);
                    tombstone.setCashDeductedMicros(0L);
                    tombstone.setPlatformCompMicros(0L);
                    tombstone.setStatus(BillingEventStatus.CANCELLED_TOMBSTONE.name());
                    tombstone.setCancelReason(reason);
                    billingEventMapper.insert(tombstone);
                    return "TOMBSTONE_CREATED";
                } catch (DuplicateKeyException race) {
                    ev = billingEventMapper.findByEventIdForUpdate(eventId);
                }
            }

            if (ev == null || !BillingEventStatus.SETTLED.name().equals(ev.getStatus())) {
                return "ALREADY_REVERSED";
            }

            int updated = billingEventMapper.markRefunded(eventId, reason);
            if (updated == 0) {
                return "ALREADY_REVERSED";
            }

            actualEventDate[0] = ev.getBizDate();
            actualAdvId[0] = ev.getAdvertiserId();
            actualCampId[0] = ev.getCampaignId();

            long gRefund = ev.getGrantDeductedMicros();
            long cRefund = ev.getCashDeductedMicros();
            long totalRefund = gRefund + cRefund;
            grossTotalRefund[0] = totalRefund;
            refundedCash[0] = cRefund;

            if (totalRefund <= 0) {
                return "REFUNDED_ZERO";
            }

            List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(ev.getAdvertiserId());
            SubAccount grant = AccountLedgerService.findSub(locked, AccountType.GRANT);
            SubAccount cash = AccountLedgerService.findSub(locked, AccountType.CASH);

            List<LedgerEntry> entries = new ArrayList<>(4);
            long expiredGrantWriteOff = 0L;

            if (gRefund > 0) {
                long before = grant.getAvailableMicros();
                long after = before + gRefund;
                long seq = grant.getLastSeqNo() + 1;

                Map<String, Long> lotSliceMap = GrantLotFefoService.parseLotSlices(ev.getGrantLotSlices());
                if (!lotSliceMap.isEmpty()) {
                    List<GrantLot> lockedLots = grantLotMapper.lockByLotNosOrdered(new ArrayList<>(lotSliceMap.keySet()));
                    for (GrantLot lot : lockedLots) {
                        long sliceAmt = lotSliceMap.getOrDefault(lot.getLotNo(), 0L);
                        if (sliceAmt <= 0) {
                            continue;
                        }
                        if (lot.getExpireAt().isAfter(reversalCheckTime) && !"EXPIRED".equals(lot.getStatus())) {
                            long newRem = Math.min(lot.getTotalMicros(), lot.getRemainingMicros() + sliceAmt);
                            grantLotMapper.updateRemainingAndStatus(lot.getId(), newRem, "ACTIVE");
                        } else {
                            expiredGrantWriteOff += sliceAmt;
                        }
                    }
                }

                entries.add(AccountLedgerService.buildEntry("REFUND_GRANT:" + eventId, ev.getAdvertiserId(), grant,
                        BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.CREDIT, gRefund, before, after, seq,
                        "Anti-fraud proportional GRANT reversal: " + reason));

                if (expiredGrantWriteOff > 0) {
                    long expBefore = after;
                    after = Math.max(0L, expBefore - expiredGrantWriteOff);
                    seq = seq + 1;
                    entries.add(AccountLedgerService.buildEntry("REFUND_GRANT_EXPIRE:" + eventId, ev.getAdvertiserId(), grant,
                            BizType.GRANT_EXPIRE, eventId, LedgerDirection.DEBIT, expBefore - after, expBefore, after, seq,
                            "Immediate write-off of refunded grant from already-expired voucher lot"));
                }
                subAccountMapper.updateBalancesAndSeq(grant.getId(), after, grant.getFrozenMicros(), seq);
                netRestoredGrant[0] = gRefund - expiredGrantWriteOff;
            }

            if (cRefund > 0) {
                long before = cash.getAvailableMicros();
                long after = before + cRefund;
                long seq = cash.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(cash.getId(), after, cash.getFrozenMicros(), seq);
                entries.add(AccountLedgerService.buildEntry("REFUND_CASH:" + eventId, ev.getAdvertiserId(), cash,
                        BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.CREDIT, cRefund, before, after, seq,
                        "Anti-fraud proportional CASH reversal: " + reason));
            }

            // Debit PLATFORM_REVENUE from co-sharded partition bucket first (or fallback to master platform row for V1 sync settlements)
            int bucketSlot = (int) (Math.abs(ev.getAdvertiserId()) & 7L);
            SubAccountBucket revBucket = bucketMapper.lockSingleBucket(0L, AccountType.PLATFORM_REVENUE.name(), bucketSlot);
            if (revBucket != null && revBucket.getAvailableMicros() >= totalRefund) {
                long revBefore = revBucket.getAvailableMicros();
                long revAfter = revBefore - totalRefund;
                long revSeq = revBucket.getLastSeqNo() + 1;
                bucketMapper.updateAvailableAndSeq(revBucket.getId(), revAfter, revSeq);
                entries.add(AccountLedgerService.buildBucketEntry("REFUND_REV_B" + bucketSlot + ":" + eventId, revBucket,
                        BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.DEBIT, totalRefund, revBefore, revAfter, revSeq,
                        "Platform revenue bucket reversal for fraud event"));
            } else {
                List<SubAccount> platSubs = subAccountMapper.lockAdvertiserOrdered(0L);
                SubAccount platRev = AccountLedgerService.findPlatformSub(platSubs, AccountType.PLATFORM_REVENUE);
                long revBefore = platRev.getAvailableMicros();
                long revAfter = revBefore - totalRefund;
                long revSeq = platRev.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(platRev.getId(), revAfter, platRev.getFrozenMicros(), revSeq);
                entries.add(AccountLedgerService.buildEntry("REFUND_REV:" + eventId, 0L, platRev,
                        BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.DEBIT, totalRefund, revBefore, revAfter, revSeq,
                        "Platform revenue reversal for fraud event"));
            }

            ledgerEntryMapper.batchInsert(entries);
            return "REFUNDED";
        });

        if ("REFUNDED".equals(txResult)) {
            metrics.recordRefund();
            long redisBalanceRestore = netRestoredGrant[0] + refundedCash[0];
            long spentRollback = grossTotalRefund[0];
            boolean sameDay = actualEventDate[0].equals(effectiveJudgeDate);
            long advId = actualAdvId[0];
            long campId = actualCampId[0];

            if (redisBalanceRestore > 0 || spentRollback > 0) {
                List<Object> luaRes = redisTemplate.execute(
                        refundBudgetScript,
                        List.of(
                                RedisKeyHelper.balKey(advId),
                                RedisKeyHelper.advSpentKey(actualEventDate[0], advId),
                                RedisKeyHelper.campSpentKey(actualEventDate[0], advId, campId),
                                RedisKeyHelper.campCapKey(advId, campId),
                                RedisKeyHelper.campStatusKey(advId, campId)
                        ),
                        String.valueOf(redisBalanceRestore),
                        sameDay ? "1" : "0",
                        String.valueOf(spentRollback)
                );
                if (luaRes != null && luaRes.size() >= 2 && "RESUMED_ACTIVE".equals(String.valueOf(luaRes.get(1)))) {
                    int casOk = campaignMapper.transitionStatusCas(
                            campId, CampaignStatus.PAUSED_DAILY_BUDGET.name(), CampaignStatus.ACTIVE.name());
                    if (casOk == 0) {
                        campaignMapper.transitionStatusCas(
                                campId, CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name(), CampaignStatus.ACTIVE.name());
                    }
                }
                statusCache.publishInvalidate(campId);
            }
            return new RefundOutcome("REFUNDED", netRestoredGrant[0], refundedCash[0], sameDay);
        }

        return new RefundOutcome(txResult, 0L, 0L, false);
    }
}
