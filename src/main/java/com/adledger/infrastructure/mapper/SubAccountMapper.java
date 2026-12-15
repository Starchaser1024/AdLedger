package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.SubAccount;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface SubAccountMapper {

    @Insert("INSERT INTO sub_account (advertiser_id, account_type, available_micros, frozen_micros, last_seq_no, version) " +
            "VALUES (#{advertiserId}, #{accountType}, #{availableMicros}, #{frozenMicros}, #{lastSeqNo}, 0)")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(SubAccount subAccount);

    @Select("SELECT * FROM sub_account WHERE advertiser_id = #{advertiserId} ORDER BY id ASC")
    List<SubAccount> findByAdvertiserId(@Param("advertiserId") Long advertiserId);

    @Select("SELECT * FROM sub_account WHERE advertiser_id = #{advertiserId} AND account_type = #{accountType}")
    SubAccount findByAdvertiserAndType(@Param("advertiserId") Long advertiserId, @Param("accountType") String accountType);

    /**
     * Global ascending PK lock ordering across advertiser & platform sub-accounts to prevent circular deadlocks.
     */
    @Select("SELECT * FROM sub_account WHERE advertiser_id IN (0, #{advertiserId}) ORDER BY id ASC FOR UPDATE")
    List<SubAccount> lockAdvertiserAndPlatformOrdered(@Param("advertiserId") Long advertiserId);

    @Select("SELECT * FROM sub_account WHERE advertiser_id = #{advertiserId} ORDER BY id ASC FOR UPDATE")
    List<SubAccount> lockAdvertiserOrdered(@Param("advertiserId") Long advertiserId);

    @Update("UPDATE sub_account SET available_micros = #{availableMicros}, frozen_micros = #{frozenMicros}, " +
            "last_seq_no = #{lastSeqNo}, version = version + 1 WHERE id = #{id}")
    int updateBalancesAndSeq(@Param("id") Long id,
                             @Param("availableMicros") Long availableMicros,
                             @Param("frozenMicros") Long frozenMicros,
                             @Param("lastSeqNo") Long lastSeqNo);
}
