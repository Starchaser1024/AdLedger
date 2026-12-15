package com.adledger.infrastructure.redis;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.adledger.domain.entity.AdCampaign;
import com.adledger.infrastructure.mapper.AdCampaignMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongConsumer;

/**
 * Two-tier campaign admission cache + Cluster-wide Lease Recall control bus:
 * - L1: Caffeine in-process W-TinyLFU cache
 * - L2: Redis HashTag campaign status ({adv:<advId>}) + Singleflight stampede protection
 * - Control Bus: Redis Pub/Sub sub-10ms cluster-wide invalidation & multi-node local lease recall
 */
@Component
public class CampaignStatusCache implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(CampaignStatusCache.class);
    private static final String RECALL_CAMP_PREFIX = "RECALL_LEASE:";
    private static final String RECALL_ALL_CMD = "RECALL_ALL";

    public record CampaignSnapshot(
            long campaignId,
            long advertiserId,
            String bidType,
            long bidPriceMicros,
            long dailyBudgetMicros,
            String status
    ) {}

    private final Cache<Long, CampaignSnapshot> l1Cache = Caffeine.newBuilder()
            .maximumSize(10_000)
            .expireAfterWrite(Duration.ofSeconds(30))
            .recordStats()
            .build();

    private final ConcurrentHashMap<Long, CompletableFuture<CampaignSnapshot>> singleflight = new ConcurrentHashMap<>();

    private final AdCampaignMapper campaignMapper;
    private final StringRedisTemplate redisTemplate;
    private final RedisMessageListenerContainer listenerContainer;

    private volatile LongConsumer campaignLeaseRecallListener;
    private volatile Runnable allLeaseRecallListener;

    public CampaignStatusCache(AdCampaignMapper campaignMapper,
                               StringRedisTemplate redisTemplate,
                               RedisMessageListenerContainer listenerContainer) {
        this.campaignMapper = campaignMapper;
        this.redisTemplate = redisTemplate;
        this.listenerContainer = listenerContainer;
    }

    @PostConstruct
    public void subscribeInvalidation() {
        listenerContainer.addMessageListener(this, new ChannelTopic(RedisKeyHelper.PUBSUB_INVALIDATE_CHANNEL));
    }

    public void registerLeaseRecallHooks(LongConsumer perCampaignHook, Runnable recallAllHook) {
        this.campaignLeaseRecallListener = perCampaignHook;
        this.allLeaseRecallListener = recallAllHook;
    }

    public CampaignSnapshot getCampaign(long campaignId) {
        CampaignSnapshot hit = l1Cache.getIfPresent(campaignId);
        if (hit != null) {
            return hit;
        }
        CompletableFuture<CampaignSnapshot> leaderFuture = new CompletableFuture<>();
        CompletableFuture<CampaignSnapshot> existing = singleflight.putIfAbsent(campaignId, leaderFuture);
        if (existing != null) {
            return existing.join();
        }
        try {
            AdCampaign db = campaignMapper.findById(campaignId);
            if (db == null) {
                leaderFuture.complete(null);
                return null;
            }
            String redisStatus = null;
            try {
                redisStatus = redisTemplate.opsForValue().get(RedisKeyHelper.campStatusKey(db.getAdvertiserId(), campaignId));
            } catch (Exception e) {
                log.warn("Redis status lookup failed for campaign {}, falling back to DB status", campaignId);
            }
            String effectiveStatus = (redisStatus != null && !redisStatus.isBlank()) ? redisStatus : db.getStatus();
            CampaignSnapshot snapshot = new CampaignSnapshot(
                    db.getId(),
                    db.getAdvertiserId(),
                    db.getBidType(),
                    db.getBidPriceMicros(),
                    db.getDailyBudgetMicros(),
                    effectiveStatus
            );
            l1Cache.put(campaignId, snapshot);
            leaderFuture.complete(snapshot);
            return snapshot;
        } catch (Throwable t) {
            leaderFuture.completeExceptionally(t);
            throw t;
        } finally {
            singleflight.remove(campaignId);
        }
    }

    public void evictLocal(long campaignId) {
        l1Cache.invalidate(campaignId);
    }

    public void evictAllLocal() {
        l1Cache.invalidateAll();
    }

    public void publishInvalidate(long campaignId) {
        l1Cache.invalidate(campaignId);
        try {
            redisTemplate.convertAndSend(RedisKeyHelper.PUBSUB_INVALIDATE_CHANNEL, String.valueOf(campaignId));
        } catch (Exception e) {
            log.warn("Failed to broadcast campaign invalidation for {}", campaignId, e);
        }
    }

    public void publishClusterRecallCampaignLease(long campaignId) {
        l1Cache.invalidate(campaignId);
        LongConsumer hook = this.campaignLeaseRecallListener;
        if (hook != null) {
            hook.accept(campaignId);
        }
        try {
            redisTemplate.convertAndSend(RedisKeyHelper.PUBSUB_INVALIDATE_CHANNEL, RECALL_CAMP_PREFIX + campaignId);
        } catch (Exception e) {
            log.warn("Failed to broadcast cluster lease recall for campaign {}", campaignId, e);
        }
    }

    public void publishClusterRecallAllLeases() {
        Runnable hook = this.allLeaseRecallListener;
        if (hook != null) {
            hook.run();
        }
        try {
            redisTemplate.convertAndSend(RedisKeyHelper.PUBSUB_INVALIDATE_CHANNEL, RECALL_ALL_CMD);
        } catch (Exception e) {
            log.warn("Failed to broadcast cluster-wide lease recall", e);
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String body = new String(message.getBody(), StandardCharsets.UTF_8).trim();
        if ("ALL".equalsIgnoreCase(body)) {
            l1Cache.invalidateAll();
            return;
        }
        if (RECALL_ALL_CMD.equalsIgnoreCase(body)) {
            Runnable hook = this.allLeaseRecallListener;
            if (hook != null) {
                hook.run();
            }
            return;
        }
        if (body.startsWith(RECALL_CAMP_PREFIX)) {
            try {
                long campId = Long.parseLong(body.substring(RECALL_CAMP_PREFIX.length()).trim());
                l1Cache.invalidate(campId);
                LongConsumer hook = this.campaignLeaseRecallListener;
                if (hook != null) {
                    hook.accept(campId);
                }
            } catch (NumberFormatException ignored) {
            }
            return;
        }
        try {
            long campId = Long.parseLong(body);
            l1Cache.invalidate(campId);
        } catch (NumberFormatException ignored) {
        }
    }
}
