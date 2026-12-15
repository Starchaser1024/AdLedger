package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.AdCampaign;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface AdCampaignMapper {

    @Insert("INSERT INTO ad_campaign (advertiser_id, name, bid_type, bid_price_micros, daily_budget_micros, status, version) " +
            "VALUES (#{advertiserId}, #{name}, #{bidType}, #{bidPriceMicros}, #{dailyBudgetMicros}, #{status}, 0)")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(AdCampaign campaign);

    @Select("SELECT * FROM ad_campaign WHERE id = #{id}")
    AdCampaign findById(@Param("id") Long id);

    @Select("<script>SELECT * FROM ad_campaign WHERE id IN " +
            "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
    List<AdCampaign> findByIds(@Param("ids") List<Long> ids);

    @Select("SELECT * FROM ad_campaign WHERE id = #{id} FOR UPDATE")
    AdCampaign findByIdForUpdate(@Param("id") Long id);

    @Select("SELECT * FROM ad_campaign WHERE advertiser_id = #{advertiserId} ORDER BY id ASC")
    List<AdCampaign> findByAdvertiserId(@Param("advertiserId") Long advertiserId);

    @Update("UPDATE ad_campaign SET status = #{status}, version = version + 1 WHERE id = #{id}")
    int updateStatus(@Param("id") Long id, @Param("status") String status);

    /**
     * Strict CAS state-machine transition: guarantees background auto-wakeup (recharge / refund / day-cut / lease-reap)
     * NEVER overwrites PAUSED_MANUAL or DRAFT campaigns!
     */
    @Update("UPDATE ad_campaign SET status = #{newStatus}, version = version + 1 WHERE id = #{id} AND status = #{expectedStatus}")
    int transitionStatusCas(@Param("id") Long id,
                            @Param("expectedStatus") String expectedStatus,
                            @Param("newStatus") String newStatus);

    @Update("UPDATE ad_campaign SET daily_budget_micros = #{dailyBudgetMicros}, status = #{status}, version = version + 1 WHERE id = #{id}")
    int updateDailyBudgetAndStatus(@Param("id") Long id,
                                   @Param("dailyBudgetMicros") Long dailyBudgetMicros,
                                   @Param("status") String status);

    @Select("SELECT * FROM ad_campaign WHERE status = 'PAUSED_DAILY_BUDGET'")
    List<AdCampaign> findDailyBudgetPausedCampaigns();
}
