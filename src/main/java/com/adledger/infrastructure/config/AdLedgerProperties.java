package com.adledger.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "adledger")
public class AdLedgerProperties {

    private final Billing billing = new Billing();
    private final KafkaTopics kafka = new KafkaTopics();

    public Billing getBilling() { return billing; }
    public KafkaTopics getKafka() { return kafka; }

    public static class Billing {
        private double tailBudgetRatio = 0.15;
        private long leaseSliceMicros = 5_000_000L;
        private long leaseTtlMs = 8_000L;
        private long rtbReservationTtlMs = 60_000L;
        private double maxBidToSliceRatio = 0.50;
        private double rateLimitQps = 50_000.0;
        private long emergencyFallbackCapMicros = 2_000_000L;

        public double getTailBudgetRatio() { return tailBudgetRatio; }
        public void setTailBudgetRatio(double tailBudgetRatio) { this.tailBudgetRatio = tailBudgetRatio; }
        public long getLeaseSliceMicros() { return leaseSliceMicros; }
        public void setLeaseSliceMicros(long leaseSliceMicros) { this.leaseSliceMicros = leaseSliceMicros; }
        public long getLeaseTtlMs() { return leaseTtlMs; }
        public void setLeaseTtlMs(long leaseTtlMs) { this.leaseTtlMs = leaseTtlMs; }
        public long getRtbReservationTtlMs() { return rtbReservationTtlMs; }
        public void setRtbReservationTtlMs(long rtbReservationTtlMs) { this.rtbReservationTtlMs = rtbReservationTtlMs; }
        public double getMaxBidToSliceRatio() { return maxBidToSliceRatio; }
        public void setMaxBidToSliceRatio(double maxBidToSliceRatio) { this.maxBidToSliceRatio = maxBidToSliceRatio; }
        public double getRateLimitQps() { return rateLimitQps; }
        public void setRateLimitQps(double rateLimitQps) { this.rateLimitQps = rateLimitQps; }
        public long getEmergencyFallbackCapMicros() { return emergencyFallbackCapMicros; }
        public void setEmergencyFallbackCapMicros(long emergencyFallbackCapMicros) { this.emergencyFallbackCapMicros = emergencyFallbackCapMicros; }
    }

    public static class KafkaTopics {
        private String billingTopic = "ad-billing-events";
        private String billingSingleTopic = "ad-billing-single-events";
        private String billingDltTopic = "ad-billing-events.DLT";

        public String getBillingTopic() { return billingTopic; }
        public void setBillingTopic(String billingTopic) { this.billingTopic = billingTopic; }
        public String getBillingSingleTopic() { return billingSingleTopic; }
        public void setBillingSingleTopic(String billingSingleTopic) { this.billingSingleTopic = billingSingleTopic; }
        public String getBillingDltTopic() { return billingDltTopic; }
        public void setBillingDltTopic(String billingDltTopic) { this.billingDltTopic = billingDltTopic; }
    }
}
