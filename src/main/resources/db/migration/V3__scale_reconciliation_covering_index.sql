-- AdLedger v3.1 Scale-Out Optimization (Discovered under 1,000-Advertiser x 500,000-Event Reconciliation):
-- 1. Covering index on billing_event(campaign_id, biz_date, status, advertiser_charged_micros)
--    eliminates leftmost-prefix miss on idx_date_adv_camp(biz_date, advertiser_id, campaign_id, status)
--    when reconciling per-campaign daily spend (avoiding 1,000 x 500,000 = 5e8 row evaluations).
-- 2. Covering index on ledger_entry(sub_account_id, account_type, direction, amount_micros)
--    converts double-entry journal net-flow verification into an index-only covering scan (Extra: Using index).

CREATE INDEX idx_camp_date_status_charge
    ON billing_event (campaign_id, biz_date, status, advertiser_charged_micros);

CREATE INDEX idx_sub_type_dir_amt
    ON ledger_entry (sub_account_id, account_type, direction, amount_micros);
