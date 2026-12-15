package com.adledger.api;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.RealtimeBillingEngine;
import com.adledger.application.bucket.HotAccountBucketService;
import com.adledger.application.campaign.CampaignBudgetService;
import com.adledger.application.grant.GrantLotFefoService;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.application.recon.ReconciliationAndStatementService;
import com.adledger.application.refund.AntiFraudRefundService;
import com.adledger.application.rtb.RtbTwoPhaseReservationService;
import com.adledger.application.sharding.GeneticSnowflakeIdGenerator;
import com.adledger.domain.AccountType;
import com.adledger.domain.BillingMode;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.Advertiser;
import com.adledger.domain.entity.DailyStatement;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.SubAccount;
import com.adledger.domain.entity.SubAccountBucket;
import com.adledger.infrastructure.idempotency.Idempotent;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1")
public class AdLedgerController {

    public record CreateAdvertiserReq(@NotBlank String name, @Min(1) long dailyBudgetMicros) {}
    public record FundAccountReq(@NotNull AccountType accountType, @NotBlank String orderNo, @Min(1) long amountMicros, String remark) {}
    public record WithdrawReq(@NotBlank String withdrawNo, @Min(1) long amountMicros) {}
    public record CreateCampaignReq(@Min(1) long advertiserId, @NotBlank String name, @NotBlank String bidType,
                                    @Min(1) long bidPriceMicros, @Min(1) long dailyBudgetMicros, boolean activate) {}
    public record AdjustBudgetReq(@Min(1) long newDailyBudgetMicros, boolean rejectBelowSpent) {}
    public record UpdateCampaignStatusReq(@NotNull CampaignStatus status) {}
    public record BillingEventReq(@NotBlank String eventId, @Min(1) long campaignId, @NotBlank String eventType,
                                  Long costMicros, LocalDate bizDate, BillingMode mode) {}
    public record AntiFraudReverseReq(@NotBlank String eventId, long advertiserId, long campaignId,
                                      LocalDate eventBizDate, @NotBlank String reason, LocalDate judgeDate) {}
    public record RtbReserveReq(@NotBlank String reservationId, @Min(1) long campaignId,
                                @Min(1) long maxBidMicros, Long ttlMs, LocalDate bizDate, Boolean disableLocalWheelForCrashTest) {}
    public record RtbCommitReq(@NotBlank String reservationId, @Min(1) long campaignId,
                               @Min(1) long clearingPriceMicros, String eventType, LocalDate bizDate) {}
    public record RtbCancelReq(@NotBlank String reservationId, @Min(1) long advertiserId,
                               @Min(1) long campaignId, LocalDate bizDate) {}
    public record IssueGrantLotReq(@NotBlank String lotNo, @Min(1) long amountMicros,
                                   @NotNull LocalDateTime expireAt, String remark) {}

    private final AccountLedgerService accountService;
    private final CampaignBudgetService campaignService;
    private final RealtimeBillingEngine billingEngine;
    private final RtbTwoPhaseReservationService rtbService;
    private final AntiFraudRefundService refundService;
    private final ReconciliationAndStatementService reconService;
    private final HotAccountBucketService bucketService;
    private final GrantLotFefoService grantLotService;
    private final GeneticSnowflakeIdGenerator snowflakeIdGenerator;
    private final SubAccountMapper subAccountMapper;
    private final StringRedisTemplate redisTemplate;
    private final AdLedgerMetrics metrics;

    public AdLedgerController(AccountLedgerService accountService,
                              CampaignBudgetService campaignService,
                              RealtimeBillingEngine billingEngine,
                              RtbTwoPhaseReservationService rtbService,
                              AntiFraudRefundService refundService,
                              ReconciliationAndStatementService reconService,
                              HotAccountBucketService bucketService,
                              GrantLotFefoService grantLotService,
                              GeneticSnowflakeIdGenerator snowflakeIdGenerator,
                              SubAccountMapper subAccountMapper,
                              StringRedisTemplate redisTemplate,
                              AdLedgerMetrics metrics) {
        this.accountService = accountService;
        this.campaignService = campaignService;
        this.billingEngine = billingEngine;
        this.rtbService = rtbService;
        this.refundService = refundService;
        this.reconService = reconService;
        this.bucketService = bucketService;
        this.grantLotService = grantLotService;
        this.snowflakeIdGenerator = snowflakeIdGenerator;
        this.subAccountMapper = subAccountMapper;
        this.redisTemplate = redisTemplate;
        this.metrics = metrics;
    }

    @GetMapping("/cluster/info")
    public Map<String, Object> getClusterNodeInfo() {
        return Map.of(
                "nodeId", billingEngine.getNodeId(),
                "snowflakeWorkerId", snowflakeIdGenerator.getWorkerId(),
                "pid", ProcessHandle.current().pid()
        );
    }

    @PostMapping("/advertisers")
    @Idempotent(prefix = "create-adv")
    public Advertiser createAdvertiser(@Valid @RequestBody CreateAdvertiserReq req) {
        return accountService.createAdvertiser(req.name(), req.dailyBudgetMicros());
    }

    @GetMapping("/advertisers/{id}/accounts")
    public Map<String, Object> getAdvertiserAccounts(@PathVariable long id) {
        List<SubAccount> subs = subAccountMapper.findByAdvertiserId(id);
        String redisBal = redisTemplate.opsForValue().get(RedisKeyHelper.balKey(id));
        return Map.of(
                "advertiserId", id,
                "subAccounts", subs,
                "redisOnlineBalanceMicros", redisBal != null ? Long.parseLong(redisBal) : 0L
        );
    }

    @PostMapping("/advertisers/{id}/fund")
    @Idempotent(prefix = "fund-account")
    public Map<String, Object> fundAccount(@PathVariable long id, @Valid @RequestBody FundAccountReq req) {
        boolean applied = accountService.fundAccount(id, req.accountType(), req.orderNo(), req.amountMicros(), req.remark());
        return Map.of("applied", applied, "orderNo", req.orderNo());
    }

    @PostMapping("/advertisers/{id}/grant-lots")
    @Idempotent(prefix = "issue-grant-lot")
    public Map<String, Object> issueGrantLot(@PathVariable long id, @Valid @RequestBody IssueGrantLotReq req) {
        boolean issued = grantLotService.issueExpiringGrantLot(id, req.lotNo(), req.amountMicros(), req.expireAt(), req.remark());
        return Map.of("issued", issued, "lotNo", req.lotNo());
    }

    @PostMapping("/advertisers/{id}/buckets/init")
    @Idempotent(prefix = "init-buckets")
    public List<SubAccountBucket> initHotBuckets(@PathVariable long id,
                                                 @RequestParam(defaultValue = "CASH") AccountType accountType,
                                                 @RequestParam(defaultValue = "8") int bucketCount) {
        return bucketService.initializeBuckets(id, accountType, bucketCount);
    }

    @PostMapping("/advertisers/{id}/withdraw/freeze")
    @Idempotent(prefix = "withdraw-freeze")
    public Map<String, Object> freezeWithdraw(@PathVariable long id, @Valid @RequestBody WithdrawReq req) {
        boolean ok = accountService.applyWithdrawFreeze(id, req.withdrawNo(), req.amountMicros());
        return Map.of("frozen", ok, "withdrawNo", req.withdrawNo());
    }

    @PostMapping("/advertisers/{id}/withdraw/settle")
    public Map<String, Object> settleWithdraw(@PathVariable long id, @Valid @RequestBody WithdrawReq req) {
        boolean ok = accountService.settleWithdraw(id, req.withdrawNo(), req.amountMicros());
        return Map.of("settled", ok, "withdrawNo", req.withdrawNo());
    }

    @PostMapping("/advertisers/{id}/withdraw/reject")
    public Map<String, Object> rejectWithdraw(@PathVariable long id, @Valid @RequestBody WithdrawReq req) {
        boolean ok = accountService.rejectWithdrawUnfreeze(id, req.withdrawNo(), req.amountMicros());
        return Map.of("unfrozen", ok, "withdrawNo", req.withdrawNo());
    }

    @GetMapping("/advertisers/{id}/ledger")
    public Map<String, Object> queryLedgerCursor(@PathVariable long id,
                                                 @RequestParam(required = false) Long cursorId,
                                                 @RequestParam(defaultValue = "50") int limit) {
        List<LedgerEntry> items = reconService.queryLedgerCursorPage(id, cursorId, limit);
        Long nextCursor = items.isEmpty() ? null : items.getLast().getId();
        return Map.of("items", items, "nextCursorId", nextCursor != null ? nextCursor : -1L);
    }

    @PostMapping("/campaigns")
    public AdCampaign createCampaign(@Valid @RequestBody CreateCampaignReq req) {
        return campaignService.createCampaign(req.advertiserId(), req.name(), req.bidType(),
                req.bidPriceMicros(), req.dailyBudgetMicros(), req.activate());
    }

    @PatchMapping("/campaigns/{id}/budget")
    public AdCampaign adjustCampaignBudget(@PathVariable long id, @Valid @RequestBody AdjustBudgetReq req) {
        return campaignService.adjustDailyBudget(id, req.newDailyBudgetMicros(), req.rejectBelowSpent());
    }

    @PatchMapping("/campaigns/{id}/status")
    public Map<String, Object> updateCampaignStatus(@PathVariable long id, @Valid @RequestBody UpdateCampaignStatusReq req) {
        campaignService.updateCampaignStatus(id, req.status());
        return Map.of("campaignId", id, "status", req.status().name());
    }

    @PostMapping("/campaigns/day-cut")
    public Map<String, Object> triggerDayCut(@RequestParam(required = false) LocalDate newBizDate) {
        LocalDate target = (newBizDate != null) ? newBizDate : LocalDate.now().plusDays(1);
        int resumed = campaignService.executeMidnightDayCut(target);
        return Map.of("newBizDate", target, "resumedCampaigns", resumed);
    }

    @PostMapping("/billing/events")
    public RealtimeBillingEngine.BillingDecision reportBillingEvent(@Valid @RequestBody BillingEventReq req) {
        BillingMode effectiveMode = (req.mode() != null) ? req.mode() : BillingMode.V3_LEASE_MICROBATCH;
        return billingEngine.processBillingEvent(
                req.eventId(), req.campaignId(), req.eventType(), req.costMicros(), req.bizDate(), effectiveMode);
    }

    @PostMapping("/billing/rtb/reserve")
    public RtbTwoPhaseReservationService.ReserveResult reserveRtb(@Valid @RequestBody RtbReserveReq req) {
        if (Boolean.TRUE.equals(req.disableLocalWheelForCrashTest())) {
            long ttl = req.ttlMs() != null ? req.ttlMs() : 2000L;
            return rtbService.reserveWithoutLocalWheelForCrashTest(
                    req.reservationId(), req.campaignId(), req.maxBidMicros(), ttl, req.bizDate());
        }
        return rtbService.reserve(req.reservationId(), req.campaignId(), req.maxBidMicros(), req.ttlMs(), req.bizDate());
    }

    @PostMapping("/billing/rtb/commit")
    public RtbTwoPhaseReservationService.CommitResult commitRtb(@Valid @RequestBody RtbCommitReq req) {
        return rtbService.commit(req.reservationId(), req.campaignId(), req.clearingPriceMicros(), req.eventType(), req.bizDate());
    }

    @PostMapping("/billing/rtb/cancel")
    public RtbTwoPhaseReservationService.CancelResult cancelRtb(@Valid @RequestBody RtbCancelReq req) {
        return rtbService.cancelOrExpire(req.reservationId(), req.advertiserId(), req.campaignId(), req.bizDate(), false);
    }

    @PostMapping("/antifraud/reverse")
    public AntiFraudRefundService.RefundOutcome reverseFraud(@Valid @RequestBody AntiFraudReverseReq req) {
        return refundService.reverseFraudEvent(
                req.eventId(), req.advertiserId(), req.campaignId(), req.eventBizDate(), req.reason(), req.judgeDate());
    }

    @PostMapping("/reconciliation/run")
    public ReconciliationAndStatementService.ReconReport runReconciliation(
            @RequestParam(required = false) LocalDate bizDate,
            @RequestParam(defaultValue = "true") boolean autoRepair) {
        return reconService.runThreeWayReconciliation(bizDate, autoRepair);
    }

    @GetMapping("/advertisers/{id}/statements")
    public List<DailyStatement> queryDailyStatements(@PathVariable long id,
                                                     @RequestParam(required = false) LocalDate statDate) {
        return reconService.getDailyStatements(id, statDate != null ? statDate : LocalDate.now());
    }

    @GetMapping("/metrics/summary")
    public Map<String, Object> getMetricsSummary() {
        return metrics.snapshot();
    }
}
