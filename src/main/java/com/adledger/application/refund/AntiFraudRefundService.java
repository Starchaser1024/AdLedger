package com.adledger.application.refund;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingEventStatus;
import com.adledger.domain.BizType;
import com.adledger.domain.LedgerDirection;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.SubAccount;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.LedgerEntryMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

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
                                  LedgerEntryMapper ledgerEntryMapper,
                                  AdCampaignMapper campaignMapper,
                                  StringRedisTemplate redisTemplate,
                                  @SuppressWarnings("rawtypes") DefaultRedisScript<List> refundBudgetScript,
                                  CampaignStatusCache statusCache,
                                  AdLedgerMetrics metrics) {
        this.txTemplate = txTemplate;
        this.billingEventMapper = billingEventMapper;
        this.subAccountMapper = subAccountMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.redisTemplate = redisTemplate;
        this.refundBudgetScript = refundBudgetScript;
        this.statusCache = statusCache;
        this.metrics = metrics;
    }

    /**
     * Anti-fraud asynchronous reversal:
     * 1. Out-of-order protection: if billing event hasn't arrived in MySQL yet, writes CANCELLED_TOMBSTONE placeholder
     * 2. Proportional original-route red-ink reversal: refunds GRANT to GRANT and CASH to CASH (blocks grant cash-out abuse)
     * 3. Same-day vs Cross-day budget policy: only same-day reversals replenish today's campaign/account daily budget
     */
    @SuppressWarnings("unchecked")
    public RefundOutcome reverseFraudEvent(String eventId, long advertiserId, long campaignId,
                                           LocalDate eventBizDate, String reason, LocalDate judgeDate) {
        LocalDate effectiveEventDate = (eventBizDate != null) ? eventBizDate : LocalDate.now();
        LocalDate effectiveJudgeDate = (judgeDate != null) ? judgeDate : LocalDate.now();

        final long[] refundedGrant = new long[]{0L};
        final long[] refundedCash = new long[]{0L};
        final LocalDate[] actualEventDate = new LocalDate[]{effectiveEventDate};
        final long[] actualAdvId = new long[]{advertiserId};
        final long[] actualCampId = new long[]{campaignId};

        String txResult = txTemplate.execute(status -> {
            BillingEvent ev = billingEventMapper.findByEventIdForUpdate(eventId);
            if (ev == null) {
                // Out-of-order arrival: anti-fraud cancellation beat the async Kafka billing settlement!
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
            refundedGrant[0] = gRefund;
            refundedCash[0] = cRefund;

            if (totalRefund <= 0) {
                return "REFUNDED_ZERO";
            }

            List<SubAccount> locked = subAccountMapper.lockAdvertiserAndPlatformOrdered(ev.getAdvertiserId());
            SubAccount grant = AccountLedgerService.findSub(locked, AccountType.GRANT);
            SubAccount cash = AccountLedgerService.findSub(locked, AccountType.CASH);
            SubAccount platRev = AccountLedgerService.findPlatformSub(locked, AccountType.PLATFORM_REVENUE);

            List<LedgerEntry> entries = new ArrayList<>(3);
            if (gRefund > 0) {
                long before = grant.getAvailableMicros();
                long after = before + gRefund;
                long seq = grant.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(grant.getId(), after, grant.getFrozenMicros(), seq);
                entries.add(AccountLedgerService.buildEntry("REFUND_GRANT:" + eventId, ev.getAdvertiserId(), grant,
                        BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.CREDIT, gRefund, before, after, seq,
                        "Anti-fraud proportional GRANT reversal: " + reason));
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

            long revBefore = platRev.getAvailableMicros();
            long revAfter = revBefore - totalRefund;
            long revSeq = platRev.getLastSeqNo() + 1;
            subAccountMapper.updateBalancesAndSeq(platRev.getId(), revAfter, platRev.getFrozenMicros(), revSeq);
            entries.add(AccountLedgerService.buildEntry("REFUND_REV:" + eventId, 0L, platRev,
                    BizType.ANTIFRAUD_REFUND, eventId, LedgerDirection.DEBIT, totalRefund, revBefore, revAfter, revSeq,
                    "Platform revenue reversal for fraud event"));

            ledgerEntryMapper.batchInsert(entries);
            return "REFUNDED";
        });

        if ("REFUNDED".equals(txResult)) {
            metrics.recordRefund();
            long totalRefund = refundedGrant[0] + refundedCash[0];
            boolean sameDay = actualEventDate[0].equals(effectiveJudgeDate);
            if (totalRefund > 0) {
                List<Object> luaRes = redisTemplate.execute(
                        refundBudgetScript,
                        List.of(
                                RedisKeyHelper.balKey(actualAdvId[0]),
                                RedisKeyHelper.advSpentKey(actualEventDate[0], actualAdvId[0]),
                                RedisKeyHelper.campSpentKey(actualEventDate[0], actualCampId[0]),
                                RedisKeyHelper.campCapKey(actualCampId[0]),
                                RedisKeyHelper.campStatusKey(actualCampId[0])
                        ),
                        String.valueOf(totalRefund),
                        sameDay ? "1" : "0"
                );
                if (luaRes != null && luaRes.size() >= 2 && "RESUMED_ACTIVE".equals(String.valueOf(luaRes.get(1)))) {
                    campaignMapper.updateStatus(actualCampId[0], "ACTIVE");
                }
                statusCache.publishInvalidate(actualCampId[0]);
            }
            return new RefundOutcome("REFUNDED", refundedGrant[0], refundedCash[0], sameDay);
        }

        return new RefundOutcome(txResult, 0L, 0L, false);
    }
}
