-- AdLedger v4.0 Cross-Node Failover Duplicate Pre-Deduction Guard:
-- Records the winning physical quota pre-deduction token (`deduct_token`) on settled billing_event rows
-- so duplicate pre-deductions from TCP-stalled / GC-unfrozen peer gateway nodes are compensated in Redis
-- while at-least-once Kafka redeliveries of the same pre-deduction remain strict no-ops.

ALTER TABLE billing_event
    ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL COMMENT 'Physical gateway pre-deduction token (TYPE:nodeId#seq)';

ALTER TABLE billing_event_0 ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL;
ALTER TABLE billing_event_1 ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL;
ALTER TABLE billing_event_2 ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL;
ALTER TABLE billing_event_3 ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL;
