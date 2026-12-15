package com.adledger.application.grant;

import com.adledger.application.account.AccountLedgerService;
import com.adledger.domain.AccountType;
import com.adledger.domain.BizType;
import com.adledger.domain.CampaignStatus;
import com.adledger.domain.LedgerDirection;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.GrantLot;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.domain.entity.SubAccount;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.GrantLotMapper;
import com.adledger.infrastructure.mapper.LedgerEntryMapper;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Multi-Lot Expiring Grant Voucher Ledger (Unified with Mainline Settlement & Reversal in v4.0):
 * 1. Atomically issues grant lots inside a SINGLE DB transaction (sub_account + ledger_entry + grant_lot + outbox_event)
 * 2. Consumes grant funds in strict FEFO (First-Expire-First-Out) order across multiple lots
 * 3. Formats/parses exact lot-allocation slices ("lotNo:micros,...") for mainline billing_event & 1:1 proportional anti-fraud reversal
 * 4. Sweeps and writes off overdue grant lots under Redisson distributed lock with CAS campaign pause protection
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
    private final OutboxAndReconMapper outboxMapper;
    private final StringRedisTemplate redisTemplate;
    private final CampaignStatusCache statusCache;
    private final RedissonClient redissonClient;

    public GrantLotFefoService(TransactionTemplate txTemplate,
                               AccountLedgerService accountLedgerService,
                               GrantLotMapper grantLotMapper,
                               SubAccountMapper subAccountMapper,
                               LedgerEntryMapper ledgerEntryMapper,
                               AdCampaignMapper campaignMapper,
                               OutboxAndReconMapper outboxMapper,
                               StringRedisTemplate redisTemplate,
                               CampaignStatusCache statusCache,
                               RedissonClient redissonClient) {
        this.txTemplate = txTemplate;
        this.accountLedgerService = accountLedgerService;
        this.grantLotMapper = grantLotMapper;
        this.subAccountMapper = subAccountMapper;
        this.ledgerEntryMapper = ledgerEntryMapper;
        this.campaignMapper = campaignMapper;
        this.outboxMapper = outboxMapper;
        this.redisTemplate = redisTemplate;
        this.statusCache = statusCache;
        this.redissonClient = redissonClient;
    }

    /**
     * Single-Transaction Atomic Grant-Lot Issuance:
     * Eliminates split-transaction divergence between sub_account(GRANT) and grant_lot!
     */
    public boolean issueExpiringGrantLot(long advertiserId, String lotNo, long amountMicros,
                                         LocalDateTime expireAt, String remark) {
        if (amountMicros <= 0) {
            throw new IllegalArgumentException("amountMicros must be positive");
        }
        String entryNo = BizType.GRANT_ISSUE.name() + ":" + lotNo;
        if (grantLotMapper.findByLotNo(lotNo) != null || ledgerEntryMapper.findByEntryNo(entryNo) != null) {
            return false;
        }

        Boolean issued = Boolean.FALSE;
        try {
            issued = txTemplate.execute(status -> {
                if (grantLotMapper.findByLotNo(lotNo) != null || ledgerEntryMapper.findByEntryNo(entryNo) != null) {
                    return false;
                }
                List<SubAccount> locked = subAccountMapper.lockAdvertiserOrdered(advertiserId);
                SubAccount grantSub = AccountLedgerService.findSub(locked, AccountType.GRANT);

                long before = grantSub.getAvailableMicros();
                long after = before + amountMicros;
                long nextSeq = grantSub.getLastSeqNo() + 1;
                subAccountMapper.updateBalancesAndSeq(grantSub.getId(), after, grantSub.getFrozenMicros(), nextSeq);

                LedgerEntry entry = AccountLedgerService.buildEntry(
                        entryNo, advertiserId, grantSub, BizType.GRANT_ISSUE,
                        lotNo, LedgerDirection.CREDIT, amountMicros, before, after, nextSeq,
                        remark != null ? remark : ("Expiring grant lot " + lotNo)
                );
                ledgerEntryMapper.insert(entry);

                GrantLot lot = new GrantLot();
                lot.setLotNo(lotNo);
                lot.setAdvertiserId(advertiserId);
                lot.setTotalMicros(amountMicros);
                lot.setRemainingMicros(amountMicros);
                lot.setExpireAt(expireAt);
                lot.setStatus("ACTIVE");
                grantLotMapper.insert(lot);

                OutboxEvent outbox = new OutboxEvent();
                outbox.setEventKey(entryNo);
                outbox.setTopic("ad-account-events");
                outbox.setShardingKey(String.valueOf(advertiserId));
                outbox.setPayload("{\"type\":\"GRANT_LOT_ISSUE\",\"advertiserId\":" + advertiserId
                        + ",\"lotNo\":\"" + lotNo + "\",\"amountMicros\":" + amountMicros + "}");
                outbox.setStatus("SENT");
                outbox.setRetryCount(0);
                outboxMapper.insertOutbox(outbox);
                return true;
            });
        } catch (DuplicateKeyException dup) {
            return false;
        }

        if (Boolean.TRUE.equals(issued)) {
            redisTemplate.opsForValue().increment(RedisKeyHelper.balKey(advertiserId), amountMicros);
            accountLedgerService.wakeBalancePausedCampaignsCas(advertiserId);
            return true;
        }
        return false;
    }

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
     * In-transaction FEFO lot allocation helper shared with mainline AccountLedgerService:
     * Mutates in-memory GrantLot objects (ordered by expire_at ASC, id ASC) and returns serialized "lotNo:micros,..." slice descriptor.
     */
    public static String allocateFromLockedLotsInMemory(List<GrantLot> activeLots,
                                                        long grantToConsume,
                                                        Map<Long, GrantLot> dirtyLotsOut) {
        if (activeLots == null || activeLots.isEmpty() || grantToConsume <= 0) {
            return null;
        }
        long rem = grantToConsume;
        StringBuilder sb = new StringBuilder(48);
        for (GrantLot lot : activeLots) {
            if (rem <= 0) {
                break;
            }
            if (lot.getRemainingMicros() <= 0 || !"ACTIVE".equals(lot.getStatus())) {
                continue;
            }
            long take = Math.min(lot.getRemainingMicros(), rem);
            long after = lot.getRemainingMicros() - take;
            lot.setRemainingMicros(after);
            if (after == 0L) {
                lot.setStatus("DEPLETED");
            }
            dirtyLotsOut.put(lot.getId(), lot);
            if (!sb.isEmpty()) {
                sb.append(',');
            }
            sb.append(lot.getLotNo()).append(':').append(take);
            rem -= take;
        }
        return sb.isEmpty() ? null : sb.toString();
    }

    public static Map<String, Long> parseLotSlices(String serialized) {
        Map<String, Long> map = new LinkedHashMap<>();
        if (serialized == null || serialized.isBlank()) {
            return map;
        }
        for (String token : serialized.split(",")) {
            int idx = token.lastIndexOf(':');
            if (idx > 0) {
                String lotNo = token.substring(0, idx).trim();
                long micros = Long.parseLong(token.substring(idx + 1).trim());
                if (!lotNo.isEmpty() && micros > 0) {
                    map.merge(lotNo, micros, Long::sum);
                }
            }
        }
        return map;
    }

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
                            int transitioned = campaignMapper.transitionStatusCas(
                                    camp.getId(), CampaignStatus.ACTIVE.name(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                            if (transitioned > 0) {
                                redisTemplate.opsForValue().set(
                                        RedisKeyHelper.campStatusKey(advId, camp.getId()),
                                        CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name()
                                );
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
