package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.DailyStatement;
import org.apache.ibatis.annotations.*;

import java.time.LocalDate;
import java.util.List;

@Mapper
public interface BillingEventMapper {

    int insert(BillingEvent event);

    int batchInsert(@Param("events") List<BillingEvent> events);

    @Select("SELECT * FROM billing_event WHERE event_id = #{eventId}")
    BillingEvent findByEventId(@Param("eventId") String eventId);

    @Select("SELECT * FROM billing_event WHERE event_id = #{eventId} FOR UPDATE")
    BillingEvent findByEventIdForUpdate(@Param("eventId") String eventId);

    List<BillingEvent> findByEventIdsForUpdate(@Param("eventIds") List<String> eventIds);

    @Update("UPDATE billing_event SET status = 'REFUNDED', cancel_reason = #{reason} WHERE event_id = #{eventId} AND status = 'SETTLED'")
    int markRefunded(@Param("eventId") String eventId, @Param("reason") String reason);

    /**
     * Atomic CAS marker ensuring a late Kafka billing event hitting an out-of-order CANCELLED_TOMBSTONE
     * rolls back pre-deducted Redis quota AT MOST ONCE even under Kafka redelivery or consumer crash.
     */
    @Update("UPDATE billing_event SET cancel_reason = CONCAT(COALESCE(cancel_reason, 'OUT_OF_ORDER_FRAUD'), ' [REDIS_ROLLED_BACK]') " +
            "WHERE event_id = #{eventId} AND status = 'CANCELLED_TOMBSTONE' " +
            "AND (cancel_reason IS NULL OR cancel_reason NOT LIKE '%[REDIS_ROLLED_BACK]')")
    int markTombstoneRedisRolledBack(@Param("eventId") String eventId);

    @Select("SELECT COALESCE(SUM(advertiser_charged_micros), 0) FROM billing_event " +
            "WHERE campaign_id = #{campaignId} AND biz_date = #{bizDate} AND status = 'SETTLED'")
    long sumSettledChargeByCampaignAndDate(@Param("campaignId") Long campaignId, @Param("bizDate") LocalDate bizDate);

    @Select("SELECT COALESCE(SUM(advertiser_charged_micros), 0) FROM billing_event " +
            "WHERE advertiser_id = #{advertiserId} AND biz_date = #{bizDate} AND status = 'SETTLED'")
    long sumSettledChargeByAdvertiserAndDate(@Param("advertiserId") Long advertiserId, @Param("bizDate") LocalDate bizDate);

    @Select("SELECT COALESCE(SUM(advertiser_charged_micros), 0) FROM billing_event WHERE status = 'SETTLED'")
    long sumAllSettledCharge();

    @Select("SELECT COALESCE(SUM(platform_comp_micros), 0) FROM billing_event WHERE status IN ('SETTLED', 'REFUNDED')")
    long sumAllPlatformComp();

    record IdSpentAgg(Long id, LocalDate bizDate, Long totalCharged) {}

    @Select("<script>SELECT campaign_id AS id, biz_date AS bizDate, COALESCE(SUM(advertiser_charged_micros), 0) AS totalCharged " +
            "FROM billing_event WHERE status = 'SETTLED' AND biz_date IN " +
            "<foreach collection='dates' item='d' open='(' separator=',' close=')'>#{d}</foreach> " +
            "AND campaign_id IN " +
            "<foreach collection='campIds' item='cid' open='(' separator=',' close=')'>#{cid}</foreach> " +
            "GROUP BY campaign_id, biz_date</script>")
    List<IdSpentAgg> sumSettledChargeByCampaignsAndDates(@Param("campIds") List<Long> campIds,
                                                         @Param("dates") List<LocalDate> dates);

    @Select("<script>SELECT advertiser_id AS id, biz_date AS bizDate, COALESCE(SUM(advertiser_charged_micros), 0) AS totalCharged " +
            "FROM billing_event WHERE status = 'SETTLED' AND biz_date IN " +
            "<foreach collection='dates' item='d' open='(' separator=',' close=')'>#{d}</foreach> " +
            "AND advertiser_id IN " +
            "<foreach collection='advIds' item='aid' open='(' separator=',' close=')'>#{aid}</foreach> " +
            "GROUP BY advertiser_id, biz_date</script>")
    List<IdSpentAgg> sumSettledChargeByAdvertisersAndDates(@Param("advIds") List<Long> advIds,
                                                           @Param("dates") List<LocalDate> dates);

    @Select("SELECT COALESCE(SUM(platform_comp_micros), 0) FROM billing_event " +
            "WHERE campaign_id = #{campaignId} AND biz_date = #{bizDate}")
    long sumPlatformCompByCampaignAndDate(@Param("campaignId") Long campaignId, @Param("bizDate") LocalDate bizDate);

    List<DailyStatement> aggregateDailyStatements(@Param("bizDate") LocalDate bizDate);
}
