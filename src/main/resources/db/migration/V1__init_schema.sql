-- 1. Advertiser master table
CREATE TABLE IF NOT EXISTS advertiser (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(128) NOT NULL,
    daily_budget_micros BIGINT NOT NULL COMMENT 'Account-level daily budget cap in micros (1 CNY = 1,000,000)',
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 2. Dual-ledger & platform sub-account table
CREATE TABLE IF NOT EXISTS sub_account (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    advertiser_id BIGINT NOT NULL COMMENT '0 denotes platform-owned revenue/compensation accounts',
    account_type VARCHAR(32) NOT NULL COMMENT 'CASH, GRANT, FROZEN, PLATFORM_REVENUE, PLATFORM_COMPENSATION',
    available_micros BIGINT NOT NULL DEFAULT 0,
    frozen_micros BIGINT NOT NULL DEFAULT 0,
    last_seq_no BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_adv_type (advertiser_id, account_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. Immutable append-only double-entry ledger journal
CREATE TABLE IF NOT EXISTS ledger_entry (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    entry_no VARCHAR(96) NOT NULL,
    advertiser_id BIGINT NOT NULL,
    sub_account_id BIGINT NOT NULL,
    account_type VARCHAR(32) NOT NULL,
    biz_type VARCHAR(32) NOT NULL COMMENT 'RECHARGE, GRANT_ISSUE, WITHDRAW_FREEZE, WITHDRAW_SETTLE, WITHDRAW_UNFREEZE, AD_DEDUCT, OVERDELIVERY_COMP, ANTIFRAUD_REFUND',
    ref_id VARCHAR(64) NOT NULL,
    direction VARCHAR(16) NOT NULL COMMENT 'CREDIT or DEBIT',
    amount_micros BIGINT NOT NULL,
    before_micros BIGINT NOT NULL,
    after_micros BIGINT NOT NULL,
    seq_no BIGINT NOT NULL,
    remark VARCHAR(255) DEFAULT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_entry_no (entry_no),
    UNIQUE KEY uk_sub_seq (sub_account_id, seq_no),
    KEY idx_adv_cursor (advertiser_id, id),
    KEY idx_ref_biz (ref_id, biz_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 4. Ad campaign & daily budget state machine table
CREATE TABLE IF NOT EXISTS ad_campaign (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    advertiser_id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    bid_type VARCHAR(16) NOT NULL COMMENT 'CPC or CPM',
    bid_price_micros BIGINT NOT NULL,
    daily_budget_micros BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'DRAFT' COMMENT 'DRAFT, ACTIVE, PAUSED_MANUAL, PAUSED_DAILY_BUDGET, PAUSED_INSUFFICIENT_BALANCE',
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    KEY idx_adv_status (advertiser_id, status),
    KEY idx_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 5. Billing event idempotency, split-deduction & anti-fraud reversal table
CREATE TABLE IF NOT EXISTS billing_event (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id VARCHAR(64) NOT NULL,
    advertiser_id BIGINT NOT NULL,
    campaign_id BIGINT NOT NULL,
    biz_date DATE NOT NULL,
    event_type VARCHAR(16) NOT NULL COMMENT 'CLICK or IMPRESSION',
    raw_cost_micros BIGINT NOT NULL,
    advertiser_charged_micros BIGINT NOT NULL DEFAULT 0,
    grant_deducted_micros BIGINT NOT NULL DEFAULT 0,
    cash_deducted_micros BIGINT NOT NULL DEFAULT 0,
    platform_comp_micros BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL COMMENT 'SETTLED, REFUNDED, CANCELLED_TOMBSTONE',
    cancel_reason VARCHAR(128) DEFAULT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_event_id (event_id),
    KEY idx_date_adv_camp (biz_date, advertiser_id, campaign_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 6. Transactional Outbox table for reliable Kafka publishing
CREATE TABLE IF NOT EXISTS outbox_event (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_key VARCHAR(96) NOT NULL,
    topic VARCHAR(64) NOT NULL,
    sharding_key VARCHAR(64) NOT NULL,
    payload TEXT NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING, SENT, FAILED',
    retry_count INT NOT NULL DEFAULT 0,
    next_retry_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_event_key (event_key),
    KEY idx_status_retry (status, next_retry_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 7. Advertiser & campaign T+1 daily clearing statement table
CREATE TABLE IF NOT EXISTS daily_statement (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    stat_date DATE NOT NULL,
    advertiser_id BIGINT NOT NULL,
    campaign_id BIGINT NOT NULL,
    impression_cnt BIGINT NOT NULL DEFAULT 0,
    click_cnt BIGINT NOT NULL DEFAULT 0,
    grant_cost_micros BIGINT NOT NULL DEFAULT 0,
    cash_cost_micros BIGINT NOT NULL DEFAULT 0,
    refund_micros BIGINT NOT NULL DEFAULT 0,
    overdelivery_comp_micros BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_date_adv_camp (stat_date, advertiser_id, campaign_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 8. Three-way reconciliation discrepancy & auto-repair audit table
CREATE TABLE IF NOT EXISTS recon_diff (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    batch_no VARCHAR(64) NOT NULL,
    biz_date DATE NOT NULL,
    advertiser_id BIGINT NOT NULL,
    campaign_id BIGINT NOT NULL DEFAULT 0,
    diff_type VARCHAR(32) NOT NULL COMMENT 'REDIS_BALANCE_DRIFT, REDIS_SPENT_DRIFT, LEDGER_BILLING_MISMATCH, MQ_LAG_PENDING',
    expected_micros BIGINT NOT NULL,
    actual_micros BIGINT NOT NULL,
    diff_micros BIGINT NOT NULL,
    repair_status VARCHAR(32) NOT NULL COMMENT 'DETECTED, AUTO_REPAIRED, MANUAL_REVIEW',
    detail VARCHAR(512) DEFAULT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_batch_no (batch_no),
    KEY idx_adv_date (advertiser_id, biz_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Pre-seed platform revenue & over-delivery compensation sub-accounts
INSERT IGNORE INTO sub_account (advertiser_id, account_type, available_micros, frozen_micros, last_seq_no, version)
VALUES
    (0, 'PLATFORM_REVENUE', 0, 0, 0, 0),
    (0, 'PLATFORM_COMPENSATION', 0, 0, 0, 0);
