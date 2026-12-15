-- AdLedger v3.3 InnoDB Lock-Order Inversion Deadlock Elimination (Verified via SHOW ENGINE INNODB STATUS):
-- Without (advertiser_id, id), `SELECT * FROM sub_account WHERE advertiser_id = ? ORDER BY id ASC FOR UPDATE`
-- allows MySQL 8 CBO to alternate between:
--   (a) uk_adv_type (advertiser_id, account_type) -> locks rows in alphabetical account_type order (CASH -> FROZEN -> GRANT)
--   (b) PRIMARY (id ASC) scan -> locks non-matching rows in id order (GRANT -> CASH -> FROZEN) before WHERE release in READ-COMMITTED,
-- causing cross-advertiser lock-order inversion deadlocks!
-- Adding idx_adv_pk (advertiser_id, id) + FORCE INDEX (idx_adv_pk) enforces strict (advertiser_id ASC, id ASC) index-range locking.

CREATE INDEX idx_adv_pk
    ON sub_account (advertiser_id, id);
