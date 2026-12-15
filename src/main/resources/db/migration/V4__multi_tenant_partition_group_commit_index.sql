-- AdLedger v3.2 Multi-Tenant Partition Group-Commit Covering Index:
-- Covers batched advertiser daily-spend aggregation across multi-tenant Kafka partition micro-batches.
CREATE INDEX idx_adv_date_status_charge
    ON billing_event (advertiser_id, biz_date, status, advertiser_charged_micros);
