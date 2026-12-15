package com.adledger.application.billing;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.LocalDate;

@JsonIgnoreProperties(ignoreUnknown = true)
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
        String traceId
) {
    public BillingMessagePayload(String eventId, long advertiserId, long campaignId,
                                 LocalDate bizDate, String eventType, long rawCostMicros,
                                 boolean redisPreDeducted) {
        this(eventId, advertiserId, campaignId, bizDate, eventType, rawCostMicros, redisPreDeducted, null, 0L, null);
    }
}
