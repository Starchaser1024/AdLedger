package com.adledger.application.billing;

import java.time.LocalDate;

public record BillingMessagePayload(
        String eventId,
        long advertiserId,
        long campaignId,
        LocalDate bizDate,
        String eventType,
        long rawCostMicros,
        boolean redisPreDeducted,
        String nodeId,
        long leaseEpoch,
        String traceId,
        String deductToken
) {
    public BillingMessagePayload(String eventId,
                                 long advertiserId,
                                 long campaignId,
                                 LocalDate bizDate,
                                 String eventType,
                                 long rawCostMicros,
                                 boolean redisPreDeducted) {
        this(eventId, advertiserId, campaignId, bizDate, eventType, rawCostMicros, redisPreDeducted, "local", 0L, null, null);
    }

    public BillingMessagePayload(String eventId,
                                 long advertiserId,
                                 long campaignId,
                                 LocalDate bizDate,
                                 String eventType,
                                 long rawCostMicros,
                                 boolean redisPreDeducted,
                                 String nodeId,
                                 long leaseEpoch,
                                 String traceId) {
        this(eventId, advertiserId, campaignId, bizDate, eventType, rawCostMicros, redisPreDeducted, nodeId, leaseEpoch, traceId, null);
    }
}
