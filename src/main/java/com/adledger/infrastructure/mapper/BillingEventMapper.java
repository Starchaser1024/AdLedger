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

    @Select("SELECT COALESCE(SUM(advertiser_charged_micros), 0) FROM billing_event " +
            "WHERE campaign_id = #{campaignId} AND biz_date = #{bizDate} AND status = 'SETTLED'")
    long sumSettledChargeByCampaignAndDate(@Param("campaignId") Long campaignId, @Param("bizDate") LocalDate bizDate);

    @Select("SELECT COALESCE(SUM(advertiser_charged_micros), 0) FROM billing_event " +
            "WHERE advertiser_id = #{advertiserId} AND biz_date = #{bizDate} AND status = 'SETTLED'")
    long sumSettledChargeByAdvertiserAndDate(@Param("advertiserId") Long advertiserId, @Param("bizDate") LocalDate bizDate);

    @Select("SELECT COALESCE(SUM(platform_comp_micros), 0) FROM billing_event " +
            "WHERE campaign_id = #{campaignId} AND biz_date = #{bizDate}")
    long sumPlatformCompByCampaignAndDate(@Param("campaignId") Long campaignId, @Param("bizDate") LocalDate bizDate);

    List<DailyStatement> aggregateDailyStatements(@Param("bizDate") LocalDate bizDate);
}
