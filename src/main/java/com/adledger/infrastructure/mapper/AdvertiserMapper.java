package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.Advertiser;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface AdvertiserMapper {

    @Insert("INSERT INTO advertiser (name, daily_budget_micros, status) VALUES (#{name}, #{dailyBudgetMicros}, #{status})")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(Advertiser advertiser);

    @Select("SELECT * FROM advertiser WHERE id = #{id}")
    Advertiser findById(@Param("id") Long id);

    @Select("<script>SELECT * FROM advertiser WHERE id IN " +
            "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
    List<Advertiser> findByIds(@Param("ids") List<Long> ids);

    @Select("SELECT * FROM advertiser WHERE id = #{id} FOR UPDATE")
    Advertiser findByIdForUpdate(@Param("id") Long id);

    @Select("SELECT * FROM advertiser WHERE status = 'ACTIVE'")
    List<Advertiser> findAllActive();

    @Update("UPDATE advertiser SET daily_budget_micros = #{dailyBudgetMicros} WHERE id = #{id}")
    int updateDailyBudget(@Param("id") Long id, @Param("dailyBudgetMicros") Long dailyBudgetMicros);
}
