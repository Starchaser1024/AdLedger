-- AdLedger v3.0 Schema Migration:
-- 1. Genetic-Sharded Ledger & Billing Tables (4 physical shards: _0 .. _3) supporting O(1) dual-dimension routing
-- 2. Super-Hotspot Sub-Account Physical Bucketing (sub_account_bucket) for lock-free multi-partition parallel settlement
-- 3. Multi-Lot Expiring Grant Ledger (grant_lot) for FEFO (First-Expire-First-Out) deduction & automated expiry write-off

-- 1A. Sharded ledger_entry_0 .. ledger_entry_3
CREATE TABLE IF NOT EXISTS ledger_entry_0 LIKE ledger_entry;
CREATE TABLE IF NOT EXISTS ledger_entry_1 LIKE ledger_entry;
CREATE TABLE IF NOT EXISTS ledger_entry_2 LIKE ledger_entry;
CREATE TABLE IF NOT EXISTS ledger_entry_3 LIKE ledger_entry;

-- 1B. Sharded billing_event_0 .. billing_event_3
CREATE TABLE IF NOT EXISTS billing_event_0 LIKE billing_event;
CREATE TABLE IF NOT EXISTS billing_event_1 LIKE billing_event;
CREATE TABLE IF NOT EXISTS billing_event_2 LIKE billing_event;
CREATE TABLE IF NOT EXISTS billing_event_3 LIKE billing_event;

-- 2. Hotspot advertiser sub-account physical buckets (bucket_idx 0 .. N-1)
CREATE TABLE IF NOT EXISTS sub_account_bucket (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    advertiser_id BIGINT NOT NULL,
    account_type VARCHAR(32) NOT NULL COMMENT 'CASH or GRANT',
    bucket_idx INT NOT NULL COMMENT '0 .. bucket_count-1, bound 1:1 to Kafka partition',
    available_micros BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_adv_type_bucket (advertiser_id, account_type, bucket_idx),
    KEY idx_adv_avail (advertiser_id, account_type, available_micros)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. Multi-batch expiring grant lots for FEFO (First-Expire-First-Out) consumption & expiry write-off
CREATE TABLE IF NOT EXISTS grant_lot (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    lot_no VARCHAR(64) NOT NULL,
    advertiser_id BIGINT NOT NULL,
    total_micros BIGINT NOT NULL,
    remaining_micros BIGINT NOT NULL,
    expire_at DATETIME(3) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE, DEPLETED, EXPIRED',
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_lot_no (lot_no),
    KEY idx_adv_fefo (advertiser_id, status, expire_at, id),
    KEY idx_status_expire (status, expire_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
