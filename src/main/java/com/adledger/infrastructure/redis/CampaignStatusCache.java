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

/**
 * Two-tier campaign admission cache:
 * L1: Caffeine in-process W-TinyLFU cache
 * L2: Redis campaign metadata + Singleflight stampede protection
 * Invalidation: Redis Pub/Sub sub-10ms cluster-wide broadcast
 */
@Component
public class CampaignStatusCache implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(CampaignStatusCache.class);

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
                redisStatus = redisTemplate.opsForValue().get(RedisKeyHelper.campStatusKey(campaignId));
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

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String body = new String(message.getBody(), StandardCharsets.UTF_8).trim();
        if ("ALL".equalsIgnoreCase(body)) {
            l1Cache.invalidateAll();
            return;
        }
        try {
            long campId = Long.parseLong(body);
            l1Cache.invalidate(campId);
        } catch (NumberFormatException ignored) {
        }
    }
}
