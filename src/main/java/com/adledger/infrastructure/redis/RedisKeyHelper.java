package com.adledger.infrastructure.redis;

import java.time.LocalDate;

/**
 * Redis Cluster 16,384-Slot HashTag Key Factory:
 * Every multi-key Lua transaction (quota lease, heartbeat, dead-node reaper, anti-fraud refund, RTB TCC reserve/commit/cancel)
 * anchors 100% of its KEYS on `{adv:<advertiserId>}`, guaranteeing identical CRC16 slot routing and zero CROSSSLOT errors
 * on production Redis Cluster deployments.
 */
public final class RedisKeyHelper {

    public static final String PUBSUB_INVALIDATE_CHANNEL = "ad:pubsub:campaign-invalidate";
    public static final String CLUSTER_WORKER_SEQ_KEY = "ad:cluster:snowflake-worker-seq";

    private RedisKeyHelper() {}

    public static String hashTag(long advId) {
        return "{adv:" + advId + "}";
    }

    public static String balKey(long advId) {
        return "ad:" + hashTag(advId) + ":bal";
    }

    public static String advSpentKey(LocalDate bizDate, long advId) {
        return "ad:" + hashTag(advId) + ":adv:spent:" + bizDate;
    }

    public static String advCapKey(long advId) {
        return "ad:" + hashTag(advId) + ":adv:cap";
    }

    public static String campSpentKey(LocalDate bizDate, long advId, long campId) {
        return "ad:" + hashTag(advId) + ":camp:spent:" + bizDate + ":" + campId;
    }

    public static String campCapKey(long advId, long campId) {
        return "ad:" + hashTag(advId) + ":camp:cap:" + campId;
    }

    public static String campStatusKey(long advId, long campId) {
        return "ad:" + hashTag(advId) + ":camp:status:" + campId;
    }

    public static String dedupKey(LocalDate bizDate, long advId, String eventId) {
        return "ad:" + hashTag(advId) + ":dedup:" + bizDate + ":" + eventId;
    }

    public static String leaseHoldKey(LocalDate bizDate, long advId, long campId) {
        return "ad:" + hashTag(advId) + ":lease:hold:" + bizDate + ":" + campId;
    }

    public static String leaseExpKey(LocalDate bizDate, long advId) {
        return "ad:" + hashTag(advId) + ":lease:exp:" + bizDate;
    }

    public static String leaseEpochKey(LocalDate bizDate, long advId, long campId) {
        return "ad:" + hashTag(advId) + ":lease:epoch:" + bizDate + ":" + campId;
    }

    public static String leaseFencedKey(LocalDate bizDate, long advId, long campId, String nodeId) {
        return "ad:" + hashTag(advId) + ":lease:fenced:" + bizDate + ":" + campId + ":" + nodeId;
    }

    public static String leaseClaimedKey(LocalDate bizDate, long advId) {
        return "ad:" + hashTag(advId) + ":lease:claimed:" + bizDate;
    }

    public static String dupPreDeductRefundKey(long advId, String eventId, String deductToken) {
        return "ad:" + hashTag(advId) + ":dup:refunded:" + eventId + ":" + deductToken;
    }

    public static String rtbResvKey(long advId, String reservationId) {
        return "ad:" + hashTag(advId) + ":rtb:resv:" + reservationId;
    }

    public static String rtbExpKey(LocalDate bizDate, long advId) {
        return "ad:" + hashTag(advId) + ":rtb:exp:" + bizDate;
    }

    /**
     * Single-key write-ahead wakeup ZSETs (accessed strictly via single-key commands outside multi-key Lua scripts):
     * Enables O(log N) expired lease & orphaned RTB reservation discovery across thousands of hash-tagged advertiser slots.
     */
    public static String globalLeaseWakeupKey(LocalDate bizDate) {
        return "ad:wakeup:lease:" + bizDate;
    }

    public static String globalRtbWakeupKey(LocalDate bizDate) {
        return "ad:wakeup:rtb:" + bizDate;
    }
}
