package com.adledger.application.sharding;

import com.adledger.domain.BillingEventStatus;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.LedgerEntry;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.stereotype.Service;

import java.sql.Date;
import java.sql.PreparedStatement;
import java.time.LocalDate;
import java.util.List;

/**
 * Dual-Database x 4-Table Genetic Routing Service (2 Physical DBs x 2 Tables = 4 Physical Shards):
 * - Shards {0, 1} -> routed via AbstractRoutingDataSource to ds0 (`ad_ledger`)
 * - Shards {2, 3} -> routed via AbstractRoutingDataSource to ds1 (`ad_ledger_ds1`)
 * - Dimension 1 (Advertiser Portal / Cursor Export): routes by advertiserId -> (ds_{(advId&3)>>1}, ledger_entry_{advId&3})
 * - Dimension 2 (Anti-Fraud / Ticket Reversal): routes purely by genetic eventId -> extracts 6-bit gene -> O(1) single-DB single-table hit!
 */
@Service
public class ShardedLedgerService {

    public static final int SHARD_COUNT = 4;

    private static final BeanPropertyRowMapper<BillingEvent> BILLING_EVENT_MAPPER =
            new BeanPropertyRowMapper<>(BillingEvent.class);
    private static final BeanPropertyRowMapper<LedgerEntry> LEDGER_ENTRY_MAPPER =
            new BeanPropertyRowMapper<>(LedgerEntry.class);

    public record ShardedWriteResult(
            String geneticEventId,
            String geneticEntryNo,
            String physicalDataSource,
            int physicalShard
    ) {
        public ShardedWriteResult(String geneticEventId, String geneticEntryNo, int physicalShard) {
            this(geneticEventId, geneticEntryNo, DualDatabaseShardRouter.dataSourceKeyForShard(physicalShard), physicalShard);
        }
    }

    private final GeneticSnowflakeIdGenerator idGenerator;
    private final DualDatabaseShardRouter shardRouter;

    public ShardedLedgerService(GeneticSnowflakeIdGenerator idGenerator,
                                DualDatabaseShardRouter shardRouter) {
        this.idGenerator = idGenerator;
        this.shardRouter = shardRouter;
    }

    public ShardedWriteResult persistGeneticShardedBilling(long advertiserId, long campaignId,
                                                           long subAccountId, String accountType,
                                                           long costMicros, long beforeMicros,
                                                           long afterMicros, long seqNo) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByAdvertiser(advertiserId, SHARD_COUNT));
        String dsKey = DualDatabaseShardRouter.dataSourceKeyForShard(shard);
        String geneticEventId = idGenerator.nextGeneticEventNo("GEV", advertiserId);
        String geneticEntryNo = idGenerator.nextGeneticEventNo("GLE", advertiserId);

        shardRouter.executeTxOnShard(shard, () -> {
            shardRouter.jdbc().update(
                    "INSERT INTO billing_event_" + shard + " (" +
                            "event_id, advertiser_id, campaign_id, biz_date, event_type, " +
                            "raw_cost_micros, advertiser_charged_micros, grant_deducted_micros, " +
                            "cash_deducted_micros, platform_comp_micros, status" +
                            ") VALUES (?, ?, ?, ?, 'CLICK', ?, ?, ?, ?, 0, ?)",
                    geneticEventId,
                    advertiserId,
                    campaignId,
                    Date.valueOf(LocalDate.now()),
                    costMicros,
                    costMicros,
                    "GRANT".equals(accountType) ? costMicros : 0L,
                    "CASH".equals(accountType) ? costMicros : 0L,
                    BillingEventStatus.SETTLED.name()
            );

            shardRouter.jdbc().update(
                    "INSERT INTO ledger_entry_" + shard + " (" +
                            "entry_no, advertiser_id, sub_account_id, account_type, biz_type, ref_id, " +
                            "direction, amount_micros, before_micros, after_micros, seq_no, remark" +
                            ") VALUES (?, ?, ?, ?, 'AD_DEDUCT', ?, 'DEBIT', ?, ?, ?, ?, ?)",
                    geneticEntryNo,
                    advertiserId,
                    subAccountId,
                    accountType,
                    geneticEventId,
                    costMicros,
                    beforeMicros,
                    afterMicros,
                    seqNo,
                    "Dual-DB (" + dsKey + ") genetic shard_" + shard
            );
            return Boolean.TRUE;
        });

        return new ShardedWriteResult(geneticEventId, geneticEntryNo, dsKey, shard);
    }

    /**
     * Co-Sharded Partition Batch Persistence:
     * Because Kafka partition P is co-sharded with (advertiserId & 7), 100% of events in partition P belong
     * to the EXACT SAME physical shard (P & 3) and physical database (ds_{(P&3)>>1}), enabling single-DB local
     * batched group-commit with ZERO cross-database XA transactions!
     */
    public int persistCoShardedPartitionBatch(int kafkaPartition, List<BillingEvent> settledEvents, List<LedgerEntry> entries) {
        if ((settledEvents == null || settledEvents.isEmpty()) && (entries == null || entries.isEmpty())) {
            return 0;
        }
        int shard = validateShard(kafkaPartition & (SHARD_COUNT - 1));
        return shardRouter.executeTxOnShard(shard, () -> {
            int inserted = 0;
            if (settledEvents != null && !settledEvents.isEmpty()) {
                String evSql = "INSERT IGNORE INTO billing_event_" + shard + " (" +
                        "event_id, advertiser_id, campaign_id, biz_date, event_type, " +
                        "raw_cost_micros, advertiser_charged_micros, grant_deducted_micros, " +
                        "cash_deducted_micros, platform_comp_micros, status, cancel_reason, grant_lot_slices" +
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
                shardRouter.jdbc().batchUpdate(evSql, settledEvents, settledEvents.size(),
                        (PreparedStatement ps, BillingEvent ev) -> {
                            ps.setString(1, ev.getEventId());
                            ps.setLong(2, ev.getAdvertiserId());
                            ps.setLong(3, ev.getCampaignId());
                            ps.setDate(4, Date.valueOf(ev.getBizDate()));
                            ps.setString(5, ev.getEventType());
                            ps.setLong(6, ev.getRawCostMicros());
                            ps.setLong(7, ev.getAdvertiserChargedMicros());
                            ps.setLong(8, ev.getGrantDeductedMicros());
                            ps.setLong(9, ev.getCashDeductedMicros());
                            ps.setLong(10, ev.getPlatformCompMicros());
                            ps.setString(11, ev.getStatus());
                            ps.setString(12, ev.getCancelReason());
                            ps.setString(13, ev.getGrantLotSlices());
                        });
                inserted = settledEvents.size();
            }
            if (entries != null && !entries.isEmpty()) {
                List<LedgerEntry> tenantEntries = entries.stream()
                        .filter(e -> e.getAdvertiserId() != null && e.getAdvertiserId() > 0 && validateShard((int) (e.getAdvertiserId() & 3)) == shard)
                        .toList();
                if (!tenantEntries.isEmpty()) {
                    String leSql = "INSERT IGNORE INTO ledger_entry_" + shard + " (" +
                            "entry_no, advertiser_id, sub_account_id, account_type, biz_type, ref_id, " +
                            "direction, amount_micros, before_micros, after_micros, seq_no, remark" +
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
                    shardRouter.jdbc().batchUpdate(leSql, tenantEntries, tenantEntries.size(),
                            (PreparedStatement ps, LedgerEntry e) -> {
                                ps.setString(1, e.getEntryNo());
                                ps.setLong(2, e.getAdvertiserId());
                                ps.setLong(3, e.getSubAccountId());
                                ps.setString(4, e.getAccountType());
                                ps.setString(5, e.getBizType());
                                ps.setString(6, e.getRefId());
                                ps.setString(7, e.getDirection());
                                ps.setLong(8, e.getAmountMicros());
                                ps.setLong(9, e.getBeforeMicros());
                                ps.setLong(10, e.getAfterMicros());
                                ps.setLong(11, e.getSeqNo());
                                ps.setString(12, e.getRemark());
                            });
                }
            }
            return inserted;
        });
    }

    /**
     * O(1) Single-Database Single-Table lookup using ONLY genetic eventId (zero advertiserId, zero cross-DB scatter-gather!).
     */
    public BillingEvent findByEventIdOnly(String geneticEventId) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByGeneticEventNo(geneticEventId, SHARD_COUNT));
        return shardRouter.executeOnShard(shard, () -> {
            List<BillingEvent> rows = shardRouter.jdbc().query(
                    "SELECT * FROM billing_event_" + shard + " WHERE event_id = ?",
                    BILLING_EVENT_MAPPER,
                    geneticEventId
            );
            return rows.isEmpty() ? null : rows.getFirst();
        });
    }

    public boolean reverseByEventIdOnly(String geneticEventId, String reason) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByGeneticEventNo(geneticEventId, SHARD_COUNT));
        return shardRouter.executeTxOnShard(shard, () -> {
            int updated = shardRouter.jdbc().update(
                    "UPDATE billing_event_" + shard + " SET status = 'REFUNDED', cancel_reason = ? " +
                            "WHERE event_id = ? AND status = 'SETTLED'",
                    reason,
                    geneticEventId
            );
            return updated > 0;
        });
    }

    public List<LedgerEntry> queryByAdvertiserCursor(long advertiserId, Long cursorId, int limit) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByAdvertiser(advertiserId, SHARD_COUNT));
        int safeLimit = Math.min(Math.max(limit, 1), 500);
        return shardRouter.executeOnShard(shard, () -> {
            if (cursorId != null) {
                return shardRouter.jdbc().query(
                        "SELECT * FROM ledger_entry_" + shard + " FORCE INDEX (idx_adv_cursor) " +
                                "WHERE advertiser_id = ? AND id < ? ORDER BY id DESC LIMIT ?",
                        LEDGER_ENTRY_MAPPER,
                        advertiserId,
                        cursorId,
                        safeLimit
                );
            }
            return shardRouter.jdbc().query(
                    "SELECT * FROM ledger_entry_" + shard + " FORCE INDEX (idx_adv_cursor) " +
                            "WHERE advertiser_id = ? ORDER BY id DESC LIMIT ?",
                    LEDGER_ENTRY_MAPPER,
                    advertiserId,
                    safeLimit
            );
        });
    }

    private static int validateShard(int shard) {
        if (shard < 0 || shard >= SHARD_COUNT) {
            throw new IllegalArgumentException("Invalid shard index: " + shard);
        }
        return shard;
    }
}
