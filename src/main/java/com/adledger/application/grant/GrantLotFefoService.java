package com.adledger.application.grant;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.domain.AccountType;
import com.adledger.domain.BizType;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.LedgerDirection;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.GrantLot;
import com.adledger.domain.entity.SubAccount;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.GrantLotMapper;
import com.adledger.infrastructure.mapper.LedgerEntryMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Multi-Lot Expiring Grant Voucher Ledger:
 * 1. Issues grant lots with distinct expiration timestamps (e.g., 7-day newcomer grant vs 90-day quarterly rebate)
 * 2. Consumes grant funds in strict FEFO (First-Expire-First-Out) order across multiple lots
 * 3. Sweeps and writes off overdue grant lots under Redisson distributed lock, syncing both MySQL GRANT sub-account & Redis online balance
 */
@Service
public class GrantLotFefoService {

    public record LotSlice(String lotNo, long consumedMicros, long lotRemainingAfter, String lotStatusAfter) {}
    public record FefoConsumeResult(long totalConsumedMicros, List<LotSlice> slices) {}
    public record ExpirySweepResult(int expiredLotCount, long totalWrittenOffMicros) {}

    private final TransactionTemplate txTemplate;
    private final AccountLedgerService accountLedgerService;
    private final GrantLotMapper grantLotMapper;
    private final SubAccountMapper subAccountMapper;
    private final LedgerEntryMapper ledgerEntryMapper;
    private final AdCampaignMapper campaignMapper;
    private final StringRedisTemplate redisTemplate;
    private final CampaignStatusCache statusCache;
    private final RedissonClient redissonClient;

    public GrantLotFefoService(TransactionTemplate txTemplate,
                               AccountLedgerService accountLedgerService,
                               GrantLotMapper grantLotMapper,
                               SubAccountMapper subAccountMapper,
                               LedgerEntryMapper ledgerEntryMapper,
                               AdCampaignMapper campaignMapper,
                               StringRedisTemplate redisTemplate,
                               CampaignStatusCache statusCache,
                               RedissonClient redissonClient) {
        this.txTemplate = txTemplate;
        this.accountLedgerService = accountLedgerService;
        this.grantLotMapper = grantLotMapper;
        this.subAccountMapper = subAccountMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.redisTemplate = redisTemplate;
        this.statusCache = statusCache;
        this.redissonClient = redissonClient;
    }

    public boolean issueExpiringGrantLot(long advertiserId, String lotNo, long amountMicros,
                                         LocalDateTime expireAt, String remark) {
        if (grantLotMapper.findByLotNo(lotNo) != null) {
            return false;
        }
        try {
            boolean funded = accountLedgerService.fundAccount(advertiserId, AccountType.GRANT, lotNo, amountMicros, remark);
            if (!funded) {
                return false;
            }
            GrantLot lot = new GrantLot();
            lot.setLotNo(lotNo);
            lot.setAdvertiserId(advertiserId);
            lot.setTotalMicros(amountMicros);
            lot.setRemainingMicros(amountMicros);
            lot.setExpireAt(expireAt);
            lot.setStatus("ACTIVE");
            grantLotMapper.insert(lot);
            return true;
        } catch (DuplicateKeyException dup) {
            return false;
        }
    }

    /**
     * FEFO (First-Expire-First-Out) multi-lot deduction:
     * Automatically splits requestedGrantMicros across active non-expired lots ordered by expire_at ASC, id ASC,
     * and atomically debits the master GRANT sub-account & Redis online balance.
     */
    public FefoConsumeResult consumeGrantFefo(long advertiserId, String refId,
                                              long requestedGrantMicros, LocalDateTime asOfTime) {
        LocalDateTime now = (asOfTime != null) ? asOfTime : LocalDateTime.now();
        List<LotSlice> slices = new ArrayList<>();

        Long consumed = txTemplate.execute(status -> {
            List<SubAccount> lockedSubs = subAccountMapper.lockAdvertiserOrdered(advertiserId);
            SubAccount grantSub = AccountLedgerService.findSub(lockedSubs, AccountType.GRANT);
            List<GrantLot> lots = grantLotMapper.lockActiveLotsFefo(advertiserId, now);

            long remainingToDeduct = Math.min(requestedGrantMicros, grantSub.getAvailableMicros());
            long actualConsumed = 0L;

            for (GrantLot lot : lots) {
                if (remainingToDeduct <= 0) {
                    break;
                }
                long take = Math.min(lot.getRemainingMicros(), remainingToDeduct);
                long afterLot = lot.getRemainingMicros() - take;
                String nextLotStatus = (afterLot == 0L) ? "DEPLETED" : "ACTIVE";
                grantLotMapper.updateRemainingAndStatus(lot.getId(), afterLot, nextLotStatus);

                slices.add(new LotSlice(lot.getLotNo(), take, afterLot, nextLotStatus));
                remainingToDeduct -= take;
                actualConsumed += take;
            }

            if (actualConsumed > 0) {
                long before = grantSub.getAvailableMicros();
                long after = before - actualConsumed;
                long seq = grantSub.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(grantSub.getId(), after, grantSub.getFrozenMicros(), seq);
                ledgerEntryMapper.insert(AccountLedgerService.buildEntry(
                        "FEFO_GRANT:" + refId, advertiserId, grantSub, BizType.AD_DEDUCT,
                        refId, LedgerDirection.DEBIT, actualConsumed, before, after, seq,
                        "FEFO grant deduction across " + slices.size() + " lot(s)"
                ));
            }
            return actualConsumed;
        });

        long totalConsumed = (consumed != null) ? consumed : 0L;
        if (totalConsumed > 0) {
            redisTemplate.opsForValue().decrement(RedisKeyHelper.balKey(advertiserId), totalConsumed);
        }
        return new FefoConsumeResult(totalConsumed, slices);
    }

    /**
     * Automated Overdue Grant Lot Write-Off Batch Job (guarded by Redisson RLock):
     * Expires overdue remaining grant funds, writes immutable GRANT_EXPIRE ledger entries,
     * and decrements Redis online balance (pausing campaigns if total advertiser balance drops to 0).
     */
    public ExpirySweepResult expireOverdueGrantLots(LocalDateTime asOfTime) {
        LocalDateTime cutoff = (asOfTime != null) ? asOfTime : LocalDateTime.now();
        RLock lock = redissonClient.getLock("ad:lock:grant-expire");
        boolean locked = false;
        try {
            locked = lock.tryLock(3, TimeUnit.SECONDS);
            if (!locked) {
                return new ExpirySweepResult(0, 0L);
            }
            List<GrantLot> overdue = grantLotMapper.findOverdueLots(cutoff, 200);
            int expiredCnt = 0;
            long totalWrittenOff = 0L;

            for (GrantLot candidate : overdue) {
                long[] advAndAmount = txTemplate.execute(status -> {
                    GrantLot lot = grantLotMapper.lockById(candidate.getId());
                    if (lot == null || !"ACTIVE".equals(lot.getStatus()) || lot.getRemainingMicros() <= 0
                            || lot.getExpireAt().isAfter(cutoff)) {
                        return new long[]{0L, 0L, 1L};
                    }
                    List<SubAccount> subs = subAccountMapper.lockAdvertiserOrdered(lot.getAdvertiserId());
                    SubAccount grantSub = AccountLedgerService.findSub(subs, AccountType.GRANT);
                    SubAccount cashSub = AccountLedgerService.findSub(subs, AccountType.CASH);

                    long writeOff = Math.min(lot.getRemainingMicros(), grantSub.getAvailableMicros());
                    grantLotMapper.updateRemainingAndStatus(lot.getId(), 0L, "EXPIRED");

                    long totalRemainingAfter = cashSub.getAvailableMicros() + (grantSub.getAvailableMicros() - writeOff);
                    if (writeOff > 0) {
                        long before = grantSub.getAvailableMicros();
                        long after = before - writeOff;
                        long seq = grantSub.getLastSeqNo() + 1;
                        subAccountMapper.updateBalancesAndSeq(grantSub.getId(), after, grantSub.getFrozenMicros(), seq);
                        ledgerEntryMapper.insert(AccountLedgerService.buildEntry(
                                "GRANT_EXPIRE:" + lot.getLotNo(), lot.getAdvertiserId(), grantSub,
                                BizType.GRANT_EXPIRE, lot.getLotNo(), LedgerDirection.DEBIT,
                                writeOff, before, after, seq, "Overdue grant lot write-off"
                        ));
                    }
                    return new long[]{lot.getAdvertiserId(), writeOff, totalRemainingAfter};
                });

                if (advAndAmount != null && advAndAmount[1] > 0) {
                    expiredCnt++;
                    totalWrittenOff += advAndAmount[1];
                    long advId = advAndAmount[0];
                    redisTemplate.opsForValue().decrement(RedisKeyHelper.balKey(advId), advAndAmount[1]);
                    if (advAndAmount[2] <= 0) {
                        for (AdCampaign camp : campaignMapper.findByAdvertiserId(advId)) {
                            if (CampaignStatus.ACTIVE.name().equals(camp.getStatus())) {
                                campaignMapper.updateStatus(camp.getId(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                                redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(camp.getId()), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                                statusCache.publishInvalidate(camp.getId());
                            }
                        }
                    }
                }
            }
            return new ExpirySweepResult(expiredCnt, totalWrittenOff);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ExpirySweepResult(0, 0L);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
