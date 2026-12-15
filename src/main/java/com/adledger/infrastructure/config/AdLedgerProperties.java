package com.adledger.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "adledger")
public class AdLedgerProperties {

    private final Billing billing = new Billing();
    private final KafkaTopics kafka = new KafkaTopics();
    private final Cluster cluster = new Cluster();
    private final Sharding sharding = new Sharding();

    public Billing getBilling() { return billing; }
    public KafkaTopics getKafka() { return kafka; }
    public Cluster getCluster() { return cluster; }
    public Sharding getSharding() { return sharding; }

    public static class Billing {
        private double tailBudgetRatio = 0.15;
        private long leaseSliceMicros = 5_000_000L;
        private long leaseTtlMs = 8_000L;
        private long rtbReservationTtlMs = 60_000L;
        private long rtbReaperGraceMs = 300L;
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
        public long getRtbReaperGraceMs() { return rtbReaperGraceMs; }
        public void setRtbReaperGraceMs(long rtbReaperGraceMs) { this.rtbReaperGraceMs = rtbReaperGraceMs; }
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
        private int partitions = 8;

        public String getBillingTopic() { return billingTopic; }
        public void setBillingTopic(String billingTopic) { this.billingTopic = billingTopic; }
        public String getBillingSingleTopic() { return billingSingleTopic; }
        public void setBillingSingleTopic(String billingSingleTopic) { this.billingSingleTopic = billingSingleTopic; }
        public String getBillingDltTopic() { return billingDltTopic; }
        public void setBillingDltTopic(String billingDltTopic) { this.billingDltTopic = billingDltTopic; }
        public int getPartitions() { return partitions; }
        public void setPartitions(int partitions) { this.partitions = partitions; }
    }

    public static class Cluster {
        /** -1 = auto-allocate unique 0..15 workerId via Redis atomic sequence; 0..15 = pinned workerId */
        private int workerId = -1;
        /** Optional human-readable node name override for multi-JVM chaos tests */
        private String nodeId = "";

        public int getWorkerId() { return workerId; }
        public void setWorkerId(int workerId) { this.workerId = workerId; }
        public String getNodeId() { return nodeId; }
        public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    }

    public static class Sharding {
        private boolean dualDbEnabled = true;
        private String ds1Database = "ad_ledger_ds1";
        private int dsPoolMaxSize = 16;

        public boolean isDualDbEnabled() { return dualDbEnabled; }
        public void setDualDbEnabled(boolean dualDbEnabled) { this.dualDbEnabled = dualDbEnabled; }
        public String getDs1Database() { return ds1Database; }
        public void setDs1Database(String ds1Database) { this.ds1Database = ds1Database; }
        public int getDsPoolMaxSize() { return dsPoolMaxSize; }
        public void setDsPoolMaxSize(int dsPoolMaxSize) { this.dsPoolMaxSize = dsPoolMaxSize; }
    }
}
