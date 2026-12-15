package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.LedgerEntry;
import org.apache.ibatis.annotations.*;

import java.util.List;

/**
 * Physical 4-shard MyBatis Mapper for billing_event_{0..3} and ledger_entry_{0..3}.
 * Enforces FORCE INDEX (idx_adv_cursor) on cursor deep pagination to prevent CBO聚簇索引回表退化.
 */
@Mapper
public interface ShardedLedgerMapper {

    @Insert("INSERT INTO billing_event_${shardIdx} (" +
            "event_id, advertiser_id, campaign_id, biz_date, event_type, " +
            "raw_cost_micros, advertiser_charged_micros, grant_deducted_micros, " +
            "cash_deducted_micros, platform_comp_micros, status, cancel_reason, grant_lot_slices" +
            ") VALUES (" +
            "#{ev.eventId}, #{ev.advertiserId}, #{ev.campaignId}, #{ev.bizDate}, #{ev.eventType}, " +
            "#{ev.rawCostMicros}, #{ev.advertiserChargedMicros}, #{ev.grantDeductedMicros}, " +
            "#{ev.cashDeductedMicros}, #{ev.platformCompMicros}, #{ev.status}, #{ev.cancelReason}, #{ev.grantLotSlices})")
    int insertShardedBillingEvent(@Param("shardIdx") int shardIdx, @Param("ev") BillingEvent ev);

    @Insert("INSERT INTO ledger_entry_${shardIdx} (" +
            "entry_no, advertiser_id, sub_account_id, account_type, biz_type, ref_id, " +
            "direction, amount_micros, before_micros, after_micros, seq_no, remark" +
            ") VALUES (" +
            "#{e.entryNo}, #{e.advertiserId}, #{e.subAccountId}, #{e.accountType}, #{e.bizType}, #{e.refId}, " +
            "#{e.direction}, #{e.amountMicros}, #{e.beforeMicros}, #{e.afterMicros}, #{e.seqNo}, #{e.remark})")
    int insertShardedLedgerEntry(@Param("shardIdx") int shardIdx, @Param("e") LedgerEntry entry);

    @Select("SELECT * FROM billing_event_${shardIdx} WHERE event_id = #{eventId}")
    BillingEvent findShardedBillingEventByEventId(@Param("shardIdx") int shardIdx, @Param("eventId") String eventId);

    @Update("UPDATE billing_event_${shardIdx} SET status = 'REFUNDED', cancel_reason = #{reason} " +
            "WHERE event_id = #{eventId} AND status = 'SETTLED'")
    int markShardedEventRefunded(@Param("shardIdx") int shardIdx,
                                 @Param("eventId") String eventId,
                                 @Param("reason") String reason);

    @Select("<script>" +
            "SELECT * FROM ledger_entry_${shardIdx} FORCE INDEX (idx_adv_cursor) " +
            "WHERE advertiser_id = #{advertiserId} " +
            "<if test='cursorId != null'> AND id &lt; #{cursorId} </if>" +
            "ORDER BY id DESC LIMIT #{limit}" +
            "</script>")
    List<LedgerEntry> queryShardedLedgerByCursor(@Param("shardIdx") int shardIdx,
                                                 @Param("advertiserId") Long advertiserId,
                                                 @Param("cursorId") Long cursorId,
                                                 @Param("limit") int limit);
}
