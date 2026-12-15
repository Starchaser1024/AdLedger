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
     * Global ascending (advertiser_id ASC, id ASC) index-range lock ordering via FORCE INDEX (idx_adv_pk)
     * prevents InnoDB CBO from alternating between uk_adv_type (alphabetical account_type lock order) and PRIMARY scan.
     */
    @Select("SELECT * FROM sub_account FORCE INDEX (idx_adv_pk) WHERE advertiser_id IN (0, #{advertiserId}) ORDER BY advertiser_id ASC, id ASC FOR UPDATE")
    List<SubAccount> lockAdvertiserAndPlatformOrdered(@Param("advertiserId") Long advertiserId);

    @Select("<script>SELECT * FROM sub_account FORCE INDEX (idx_adv_pk) WHERE advertiser_id = 0 OR advertiser_id IN " +
            "<foreach collection='advIds' item='id' open='(' separator=',' close=')'>#{id}</foreach> " +
            "ORDER BY advertiser_id ASC, id ASC FOR UPDATE</script>")
    List<SubAccount> lockMultiAdvertisersAndPlatformOrdered(@Param("advIds") List<Long> advIds);

    @Select("<script>SELECT * FROM sub_account FORCE INDEX (idx_adv_pk) WHERE advertiser_id IN " +
            "<foreach collection='advIds' item='id' open='(' separator=',' close=')'>#{id}</foreach> " +
            "ORDER BY advertiser_id ASC, id ASC FOR UPDATE</script>")
    List<SubAccount> lockMultiAdvertisersOrderedOnly(@Param("advIds") List<Long> advIds);

    @Select("SELECT * FROM sub_account FORCE INDEX (idx_adv_pk) WHERE advertiser_id = #{advertiserId} ORDER BY id ASC FOR UPDATE")
    List<SubAccount> lockAdvertiserOrdered(@Param("advertiserId") Long advertiserId);

    @Update("UPDATE sub_account SET available_micros = #{availableMicros}, frozen_micros = #{frozenMicros}, " +
            "last_seq_no = #{lastSeqNo}, version = version + 1 WHERE id = #{id}")
    int updateBalancesAndSeq(@Param("id") Long id,
                             @Param("availableMicros") Long availableMicros,
                             @Param("frozenMicros") Long frozenMicros,
                             @Param("lastSeqNo") Long lastSeqNo);

    @Update("<script>UPDATE sub_account SET " +
            "available_micros = CASE id <foreach collection='subs' item='s'>WHEN #{s.id} THEN #{s.availableMicros} </foreach>END, " +
            "frozen_micros = CASE id <foreach collection='subs' item='s'>WHEN #{s.id} THEN #{s.frozenMicros} </foreach>END, " +
            "last_seq_no = CASE id <foreach collection='subs' item='s'>WHEN #{s.id} THEN #{s.lastSeqNo} </foreach>END, " +
            "version = version + 1 " +
            "WHERE id IN <foreach collection='subs' item='s' open='(' separator=',' close=')'>#{s.id}</foreach></script>")
    int batchUpdateBalancesAndSeq(@Param("subs") List<SubAccount> subs);
}
