package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.GrantLot;
import org.apache.ibatis.annotations.*;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface GrantLotMapper {

    @Insert("INSERT INTO grant_lot (lot_no, advertiser_id, total_micros, remaining_micros, expire_at, status, version) " +
            "VALUES (#{lotNo}, #{advertiserId}, #{totalMicros}, #{remainingMicros}, #{expireAt}, #{status}, 0)")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(GrantLot lot);

    @Select("SELECT * FROM grant_lot WHERE lot_no = #{lotNo}")
    GrantLot findByLotNo(@Param("lotNo") String lotNo);

    /**
     * FEFO (First-Expire-First-Out) row lock query hitting idx_adv_fefo (advertiser_id, status, expire_at, id).
     */
    @Select("SELECT * FROM grant_lot WHERE advertiser_id = #{advertiserId} AND status = 'ACTIVE' " +
            "AND remaining_micros > 0 AND expire_at > #{asOfTime} ORDER BY expire_at ASC, id ASC FOR UPDATE")
    List<GrantLot> lockActiveLotsFefo(@Param("advertiserId") Long advertiserId,
                                      @Param("asOfTime") LocalDateTime asOfTime);

    @Select("SELECT * FROM grant_lot WHERE status = 'ACTIVE' AND remaining_micros > 0 AND expire_at <= #{asOfTime} " +
            "ORDER BY id ASC LIMIT #{limit}")
    List<GrantLot> findOverdueLots(@Param("asOfTime") LocalDateTime asOfTime, @Param("limit") int limit);

    @Select("SELECT * FROM grant_lot WHERE id = #{id} FOR UPDATE")
    GrantLot lockById(@Param("id") Long id);

    @Update("UPDATE grant_lot SET remaining_micros = #{remainingMicros}, status = #{status}, version = version + 1 WHERE id = #{id}")
    int updateRemainingAndStatus(@Param("id") Long id,
                                 @Param("remainingMicros") Long remainingMicros,
                                 @Param("status") String status);
}
