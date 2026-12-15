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
        redisTemplate.opsForValue().set(RedisKeyHelper.campCapKey(created.getId()), String.valueOf(dailyBudgetMicros));
        redisTemplate.opsForValue().setIfAbsent(RedisKeyHelper.campSpentKey(today, created.getId()), "0");
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(created.getId()), initStatus);
        statusCache.publishInvalidate(created.getId());
        return created;
    }

    /**
     * Online dynamic daily budget adjustment:
     * - Caller recalls active lease slices before adjustment
     * - Rejects lowering below already-consumed online spend unless enforcePauseOnFloor=true
     * - Automatically wakes PAUSED_DAILY_BUDGET campaigns when budget is raised and balance > 0
     */
    public AdCampaign adjustDailyBudget(long campaignId, long newDailyBudgetMicros, boolean rejectBelowSpent) {
        if (newDailyBudgetMicros <= 0) {
            throw new IllegalArgumentException("newDailyBudgetMicros must be positive");
        }
        LocalDate today = LocalDate.now();
        String spentStr = redisTemplate.opsForValue().get(RedisKeyHelper.campSpentKey(today, campaignId));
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
                if (availBal > 0) {
                    nextStatus = CampaignStatus.ACTIVE.name();
                } else {
                    nextStatus = CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name();
                }
            }
            campaignMapper.updateDailyBudgetAndStatus(campaignId, newDailyBudgetMicros, nextStatus);
            camp.setDailyBudgetMicros(newDailyBudgetMicros);
            camp.setStatus(nextStatus);
            return camp;
        });

        Objects.requireNonNull(updated);
        redisTemplate.opsForValue().set(RedisKeyHelper.campCapKey(campaignId), String.valueOf(newDailyBudgetMicros));
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(campaignId), updated.getStatus());
        statusCache.publishInvalidate(campaignId);
        return updated;
    }

    public void updateCampaignStatus(long campaignId, CampaignStatus newStatus) {
        txTemplate.executeWithoutResult(s -> campaignMapper.updateStatus(campaignId, newStatus.name()));
        redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(campaignId), newStatus.name());
        statusCache.publishInvalidate(campaignId);
    }

    /**
     * Midnight Day-Cut automatic reset guarded by Redisson RLock (with Watchdog renewal):
     * Resumes ONLY campaigns paused due to daily budget exhaustion (PAUSED_DAILY_BUDGET),
     * never resuming PAUSED_INSUFFICIENT_BALANCE or PAUSED_MANUAL.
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
                long availBal = subAccountMapper.findByAdvertiserId(camp.getAdvertiserId()).stream()
                        .filter(s -> "CASH".equals(s.getAccountType()) || "GRANT".equals(s.getAccountType()))
                        .mapToLong(SubAccount::getAvailableMicros)
                        .sum();
                redisTemplate.opsForValue().set(RedisKeyHelper.campSpentKey(newBizDate, camp.getId()), "0");
                redisTemplate.opsForValue().set(RedisKeyHelper.advSpentKey(newBizDate, camp.getAdvertiserId()), "0");
                if (availBal > 0) {
                    campaignMapper.updateStatus(camp.getId(), CampaignStatus.ACTIVE.name());
                    redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(camp.getId()), CampaignStatus.ACTIVE.name());
                    resumed++;
                } else {
                    campaignMapper.updateStatus(camp.getId(), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
                    redisTemplate.opsForValue().set(RedisKeyHelper.campStatusKey(camp.getId()), CampaignStatus.PAUSED_INSUFFICIENT_BALANCE.name());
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
