package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.DailyStatement;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.domain.entity.ReconDiff;
import org.apache.ibatis.annotations.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface OutboxAndReconMapper {

    @Insert("INSERT INTO outbox_event (event_key, topic, sharding_key, payload, status, retry_count, next_retry_at) " +
            "VALUES (#{eventKey}, #{topic}, #{shardingKey}, #{payload}, #{status}, #{retryCount}, CURRENT_TIMESTAMP(3))")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insertOutbox(OutboxEvent event);

    /**
     * Multi-node cluster-safe Outbox batch claim using MySQL 8.0 FOR UPDATE SKIP LOCKED:
     * Multiple JVM instances poll concurrently without blocking each other or sending duplicate Kafka messages!
     * Also reclaims orphaned PROCESSING rows stuck >30s after a node crash.
     */
    @Select("SELECT * FROM outbox_event " +
            "WHERE (status = 'PENDING' AND next_retry_at <= CURRENT_TIMESTAMP(3)) " +
            "   OR (status = 'PROCESSING' AND updated_at <= DATE_SUB(CURRENT_TIMESTAMP(3), INTERVAL 30 SECOND)) " +
            "ORDER BY id ASC LIMIT #{limit} FOR UPDATE SKIP LOCKED")
    List<OutboxEvent> lockClaimableOutboxSkipLocked(@Param("limit") int limit);

    @Update("<script>UPDATE outbox_event SET status = 'PROCESSING' WHERE id IN " +
            "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
    int markOutboxProcessingBatch(@Param("ids") List<Long> ids);

    @Update("UPDATE outbox_event SET status = 'SENT' WHERE id = #{id}")
    int markOutboxSent(@Param("id") Long id);

    @Update("UPDATE outbox_event SET retry_count = retry_count + 1, next_retry_at = #{nextRetryAt}, " +
            "status = CASE WHEN retry_count + 1 >= 8 THEN 'FAILED' ELSE 'PENDING' END WHERE id = #{id}")
    int markOutboxRetry(@Param("id") Long id, @Param("nextRetryAt") LocalDateTime nextRetryAt);

    int upsertDailyStatement(DailyStatement statement);

    int batchUpsertDailyStatements(@Param("statements") List<DailyStatement> statements);

    @Select("SELECT * FROM daily_statement WHERE advertiser_id = #{advertiserId} AND stat_date = #{statDate} ORDER BY campaign_id ASC")
    List<DailyStatement> findStatements(@Param("advertiserId") Long advertiserId, @Param("statDate") LocalDate statDate);

    @Insert("INSERT INTO recon_diff (batch_no, biz_date, advertiser_id, campaign_id, diff_type, expected_micros, actual_micros, diff_micros, repair_status, detail) " +
            "VALUES (#{batchNo}, #{bizDate}, #{advertiserId}, #{campaignId}, #{diffType}, #{expectedMicros}, #{actualMicros}, #{diffMicros}, #{repairStatus}, #{detail})")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insertReconDiff(ReconDiff diff);

    @Select("SELECT COUNT(*) FROM recon_diff WHERE diff_type = #{diffType} AND detail = #{detail}")
    int countReconDiffByTypeAndDetail(@Param("diffType") String diffType, @Param("detail") String detail);

    @Select("SELECT * FROM recon_diff WHERE batch_no = #{batchNo} ORDER BY id ASC")
    List<ReconDiff> findReconDiffsByBatch(@Param("batchNo") String batchNo);
}
