package com.adledger.infrastructure.redis;

import java.time.LocalDate;

public final class RedisKeyHelper {

    public static final String PUBSUB_INVALIDATE_CHANNEL = "ad:pubsub:campaign-invalidate";

    private RedisKeyHelper() {}

    public static String balKey(long advId) {
        return "ad:bal:" + advId;
    }

    public static String advSpentKey(LocalDate bizDate, long advId) {
        return "ad:adv:spent:" + bizDate + ":" + advId;
    }

    public static String advCapKey(long advId) {
        return "ad:adv:cap:" + advId;
    }

    public static String campSpentKey(LocalDate bizDate, long campId) {
        return "ad:camp:spent:" + bizDate + ":" + campId;
    }

    public static String campCapKey(long campId) {
        return "ad:camp:cap:" + campId;
    }

    public static String campStatusKey(long campId) {
        return "ad:camp:status:" + campId;
    }

    public static String dedupKey(LocalDate bizDate, String eventId) {
        return "ad:dedup:" + bizDate + ":" + eventId;
    }

    public static String leaseHoldKey(LocalDate bizDate, long campId) {
        return "ad:lease:hold:" + bizDate + ":" + campId;
    }

    public static String leaseExpKey(LocalDate bizDate) {
        return "ad:lease:exp:" + bizDate;
    }

    public static String leaseEpochKey(LocalDate bizDate, long campId) {
        return "ad:lease:epoch:" + bizDate + ":" + campId;
    }

    public static String leaseFencedKey(LocalDate bizDate, long campId, String nodeId) {
        return "ad:lease:fenced:" + bizDate + ":" + campId + ":" + nodeId;
    }

    public static String rtbResvKey(String reservationId) {
        return "ad:rtb:resv:" + reservationId;
    }
}
