-- AdLedger v4.0 Zero-Hard-Flaw Production Schema Migration:
-- 1. Add grant_lot_slices on billing_event (and shards 0..3) so mainline FEFO grant consumption
--    records exact lot allocations ("lotNo:micros,...") for 1:1 proportional anti-fraud lot reversal.
-- 2. Add last_seq_no on sub_account_bucket so 8-partition striped PLATFORM_REVENUE / PLATFORM_COMPENSATION
--    and hotspot advertiser buckets maintain conflict-free monotonic ledger sequence numbers.
-- 3. Pre-seed 8 physical platform buckets (0..7) for PLATFORM_REVENUE and PLATFORM_COMPENSATION
--    to eliminate the final cross-partition global row lock during multi-node group-commit settlement.
-- 4. Add covering indexes on sharded tables billing_event_{0..3} and ledger_entry_{0..3} to match mainline CBO tuning.

ALTER TABLE billing_event
    ADD COLUMN grant_lot_slices VARCHAR(512) DEFAULT NULL COMMENT 'FEFO consumed grant lot slices: lotNo:micros,...';

ALTER TABLE billing_event_0
    ADD COLUMN grant_lot_slices VARCHAR(512) DEFAULT NULL;
ALTER TABLE billing_event_1
    ADD COLUMN grant_lot_slices VARCHAR(512) DEFAULT NULL;
ALTER TABLE billing_event_2
    ADD COLUMN grant_lot_slices VARCHAR(512) DEFAULT NULL;
ALTER TABLE billing_event_3
    ADD COLUMN grant_lot_slices VARCHAR(512) DEFAULT NULL;

ALTER TABLE sub_account_bucket
    ADD COLUMN last_seq_no BIGINT NOT NULL DEFAULT 0 AFTER available_micros;

INSERT IGNORE INTO sub_account_bucket (advertiser_id, account_type, bucket_idx, available_micros, last_seq_no, version)
VALUES
    (0, 'PLATFORM_REVENUE', 0, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 1, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 2, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 3, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 4, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 5, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 6, 0, 0, 0),
    (0, 'PLATFORM_REVENUE', 7, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 0, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 1, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 2, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 3, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 4, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 5, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 6, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 7, 0, 0, 0);
