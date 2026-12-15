package com.adledger.application.billing;

import java.time.LocalDate;

public record BillingMessagePayload(
        String eventId,
        long advertiserId,
        long campaignId,
        LocalDate bizDate,
        String eventType,
        long rawCostMicros,
        boolean redisPreDeducted
) {}
