package com.adledger.application.campaign;

import com.adledger.domain.CampaignStatus;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.domain.entity.SubAccount;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import com.adledger.infrastructure.mapper.BillingEventMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import com.adledger.infrastructure.redis.CampaignStatusCache;
import com.adledger.infrastructure.redis.RedisKeyHelper;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

@Service
public class CampaignBudgetService {

    private static final Logger log = LoggerFactory.getLogger(CampaignBudgetService.class);

    private final TransactionTemplate txTemplate;
    private final AdCampaignMapper campaignMapper;
    private final SubAccountMapper subAccountMapper;
    private final BillingEventMapper billingEventMapper;
    private final StringRedisTemplate redisTemplate;
    private final CampaignStatusCache statusCache;
    private final RedissonClient redissonClient;

    public CampaignBudgetService(TransactionTemplate txTemplate,
                                 AdCampaignMapper campaignMapper,
                                 SubAccountMapper subAccountMapper,
                                 BillingEventMapper billingEventMapper,
                                 StringRedisTemplate redisTemplate,
                                 CampaignStatusCache statusCache,
                                 RedissonClient redissonClient) {
        this.txTemplate = txTemplate;
        this.campaignMapper = campaignMapper;
        this.subAccountMapper = subAccountMapper;
        this.billingEventMapper = billingEventMapper;
        this.redisTemplate = redisTemplate;
        this.statusCache = statusCache;
        this.redissonClient = redissonClient;
    }

    public AdCampaign createCampaign(long advertiserId, String name, String bidType,
                                     long bidPriceMicros, long dailyBudgetMicros, boolean activate) {
        if (bidPriceMicros <= 0 || dailyBudgetMicros <= 0) {
            throw new IllegalArgumentException("Bid price and daily budget must be positive");
        }
        String initStatus = activate ? CampaignStatus.ACTIVE.name() : CampaignStatus.DRAFT.name();
        AdCampaign created = txTemplate.execute(status -> {
            AdCampaign c = new AdCampaign();
            c.setAdvertiserId(advertiserId);
            c.setName(name);
            c.setBidType(bidType);
            c.setBidPriceMicros(bidPriceMicros);
            c.setDailyBudgetMicros(dailyBudgetMicros);
            c.setStatus(initStatus);
            campaignMapper.insert(c);
            return c;
        });

        Objects.requireNonNull(created);
        LocalDate today = LocalDate.now();
        redisTemplate.opsForValue().set(RedisKeyHelper.campCapKey(advertiserId, created.getId()), String.valueOf(dailyBudgetMicros));
        redisTemplate.opsForValue().setIfAbsent(RedisKeyHelper.campSpentKey(today, advertiserId, created.getId()), "0");
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(advertiserId, created.getId()), initStatus);
        statusCache.publishInvalidate(created.getId());
        return created;
    }

    /**
     * Cluster-safe online dynamic daily budget adjustment:
     * 1. Broadcasts cluster-wide Pub/Sub RECALL_LEASE:<campaignId> so ALL gateway nodes drain held lease slices
     * 2. Validates newDailyBudgetMicros against max(Redis in-flight spend, MySQL settled spend)
     * 3. Transitions PAUSED_DAILY_BUDGET -> ACTIVE only under row lock and never resurrects PAUSED_MANUAL
     */
    public AdCampaign adjustDailyBudget(long campaignId, long newDailyBudgetMicros, boolean rejectBelowSpent) {
        if (newDailyBudgetMicros <= 0) {
            throw new IllegalArgumentException("newDailyBudgetMicros must be positive");
        }
        AdCampaign pre = campaignMapper.findById(campaignId);
        if (pre == null) {
            throw new IllegalArgumentException("Campaign not found: " + campaignId);
        }

        statusCache.publishClusterRecallCampaignLease(campaignId);

        LocalDate today = LocalDate.now();
        String spentStr = redisTemplate.opsForValue().get(RedisKeyHelper.campSpentKey(today, pre.getAdvertiserId(), campaignId));
        long redisSpent = spentStr != null ? Long.parseLong(spentStr) : 0L;
        long dbSpent = billingEventMapper.sumSettledChargeByCampaignAndDate(campaignId, today);
        long effectiveSpent = Math.max(redisSpent, dbSpent);

        if (rejectBelowSpent && newDailyBudgetMicros < effectiveSpent) {
            throw new IllegalStateException("Cannot lower daily budget (" + newDailyBudgetMicros
                    + ") below already consumed/in-flight spend (" + effectiveSpent + ")");
        }

        AdCampaign updated = txTemplate.execute(status -> {
            AdCampaign camp = campaignMapper.findByIdForUpdate(campaignId);
            if (camp == null) {
                throw new IllegalArgumentException("Campaign not found: " + campaignId);
            }
            String nextStatus = camp.getStatus();
            if (newDailyBudgetMicros <= effectiveSpent && CampaignStatus.ACTIVE.name().equals(nextStatus)) {
                nextStatus = CampaignStatus.PAUSED_DAILY_BUDGET.name();
            } else if (newDailyBudgetMicros > effectiveSpent
                    && CampaignStatus.PAUSED_DAILY_BUDGET.name().equals(nextStatus)) {
                long availBal = subAccountMapper.findByAdvertiserId(camp.getAdvertiserId()).stream()
                        .filter(s -> "CASH".equals(s.getAccountType()) || "GRANT".equals(s.getAccountType()))
                        .mapToLong(SubAccount::getAvailableMicros)
                        .sum();
                nextStatus = (availBal > 0)
                        ? CampaignStatus.ACTIVE.name()
                        : CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name();
            }
            campaignMapper.updateDailyBudgetAndStatus(campaignId, newDailyBudgetMicros, nextStatus);
            camp.setDailyBudgetMicros(newDailyBudgetMicros);
            camp.setStatus(nextStatus);
            return camp;
        });

        Objects.requireNonNull(updated);
        redisTemplate.opsForValue().set(RedisKeyHelper.campCapKey(updated.getAdvertiserId(), campaignId), String.valueOf(newDailyBudgetMicros));
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(updated.getAdvertiserId(), campaignId), updated.getStatus());
        statusCache.publishInvalidate(campaignId);
        return updated;
    }

    public void updateCampaignStatus(long campaignId, CampaignStatus newStatus) {
        AdCampaign camp = campaignMapper.findById(campaignId);
        if (camp == null) {
            return;
        }
        if (newStatus == CampaignStatus.PAUSED_MANUAL) {
            statusCache.publishClusterRecallCampaignLease(campaignId);
        }
        txTemplate.executeWithoutResult(s -> campaignMapper.updateStatus(campaignId, newStatus.name()));
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(camp.getAdvertiserId(), campaignId), newStatus.name());
        statusCache.publishInvalidate(campaignId);
    }

    /**
     * Automatic state-machine CAS transition used by background threads (reaper / exhaustion / auto-wakeup):
     * Never overwrites PAUSED_MANUAL or DRAFT!
     */
    public boolean transitionCampaignStatusCas(long campaignId, CampaignStatus expectedStatus, CampaignStatus newStatus) {
        AdCampaign camp = campaignMapper.findById(campaignId);
        if (camp == null) {
            return false;
        }
        Integer rows = txTemplate.execute(s ->
                campaignMapper.transitionStatusCas(campaignId, expectedStatus.name(), newStatus.name()));
        if (rows != null && rows > 0) {
            redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(camp.getAdvertiserId(), campaignId), newStatus.name());
            statusCache.publishInvalidate(campaignId);
            return true;
        }
        return false;
    }

    /**
     * Midnight Day-Cut automatic reset guarded by Redisson RLock + strict CAS state guard:
     * Resumes ONLY campaigns still in PAUSED_DAILY_BUDGET, never touching PAUSED_MANUAL or PAUSED_INSUFFICIENT_BALANCE.
     */
    public int executeMidnightDayCut(LocalDate newBizDate) {
        RLock lock = redissonClient.getLock("ad:lock:daycut:" + newBizDate);
        boolean locked = false;
        try {
            locked = lock.tryLock(2, TimeUnit.SECONDS);
            if (!locked) {
                log.info("Day-cut for {} already running on another instance", newBizDate);
                return 0;
            }
            List<AdCampaign> budgetPaused = campaignMapper.findDailyBudgetPausedCampaigns();
            int resumed = 0;
            for (AdCampaign camp : budgetPaused) {
                long advId = camp.getAdvertiserId();
                long availBal = subAccountMapper.findByAdvertiserId(advId).stream()
                        .filter(s -> "CASH".equals(s.getAccountType()) || "GRANT".equals(s.getAccountType()))
                        .mapToLong(SubAccount::getAvailableMicros)
                        .sum();
                redisTemplate.opsForValue().set(RedisKeyHelper.campSpentKey(newBizDate, advId, camp.getId()), "0");
                redisTemplate.opsForValue().set(RedisKeyHelper.advSpentKey(newBizDate, advId), "0");
                CampaignStatus target = (availBal > 0)
                        ? CampaignStatus.ACTIVE
                        : CampaignStatus.PAUSED_INSUFFICIENT_BALANCE;
                int updated = campaignMapper.transitionStatusCas(
                        camp.getId(), CampaignStatus.PAUSED_DAILY_BUDGET.name(), target.name());
                if (updated > 0) {
                    redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(advId, camp.getId()), target.name());
                    if (target == CampaignStatus.ACTIVE) {
                        resumed++;
                    }
                }
            }
            redisTemplate.convertAndSend(RedisKeyHelper.PUBSUB_INVALIDATE_CHANNEL, "ALL");
            statusCache.evictAllLocal();
            return resumed;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
