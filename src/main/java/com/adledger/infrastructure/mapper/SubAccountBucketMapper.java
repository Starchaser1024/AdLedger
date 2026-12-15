package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.SubAccountBucket;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface SubAccountBucketMapper {

    @Insert("INSERT INTO sub_account_bucket (advertiser_id, account_type, bucket_idx, available_micros, last_seq_no, version) " +
            "VALUES (#{advertiserId}, #{accountType}, #{bucketIdx}, #{availableMicros}, #{lastSeqNo}, 0)")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(SubAccountBucket bucket);

    @Insert("INSERT IGNORE INTO sub_account_bucket (advertiser_id, account_type, bucket_idx, available_micros, last_seq_no, version) " +
            "VALUES (0, #{accountType}, #{bucketIdx}, 0, 0, 0)")
    int ensurePlatformBucket(@Param("accountType") String accountType, @Param("bucketIdx") int bucketIdx);

    @Select("SELECT * FROM sub_account_bucket WHERE advertiser_id = #{advertiserId} AND account_type = #{accountType} ORDER BY bucket_idx ASC")
    List<SubAccountBucket> findByAdvertiserAndType(@Param("advertiserId") Long advertiserId,
                                                   @Param("accountType") String accountType);

    @Select("SELECT * FROM sub_account_bucket WHERE advertiser_id = 0 AND bucket_idx = #{bucketIdx} ORDER BY id ASC FOR UPDATE")
    List<SubAccountBucket> lockPlatformBucketsForSlot(@Param("bucketIdx") int bucketIdx);

    @Select("SELECT * FROM sub_account_bucket WHERE advertiser_id = #{advertiserId} AND account_type = #{accountType} " +
            "AND bucket_idx = #{bucketIdx} FOR UPDATE")
    SubAccountBucket lockSingleBucket(@Param("advertiserId") Long advertiserId,
                                      @Param("accountType") String accountType,
                                      @Param("bucketIdx") int bucketIdx);

    @Select("SELECT * FROM sub_account_bucket WHERE advertiser_id = #{advertiserId} AND account_type = #{accountType} " +
            "AND bucket_idx != #{excludeBucketIdx} AND available_micros > 0 ORDER BY available_micros DESC LIMIT 1")
    SubAccountBucket findRichestDonorBucket(@Param("advertiserId") Long advertiserId,
                                            @Param("accountType") String accountType,
                                            @Param("excludeBucketIdx") int excludeBucketIdx);

    /**
     * Ascending PK lock ordering on donor + receiver buckets prevents circular deadlocks during concurrent cross-bucket rebalance!
     */
    @Select("SELECT * FROM sub_account_bucket WHERE id IN (#{id1}, #{id2}) ORDER BY id ASC FOR UPDATE")
    List<SubAccountBucket> lockBucketPairOrdered(@Param("id1") Long id1, @Param("id2") Long id2);

    @Update("UPDATE sub_account_bucket SET available_micros = #{availableMicros}, version = version + 1 WHERE id = #{id}")
    int updateAvailable(@Param("id") Long id, @Param("availableMicros") Long availableMicros);

    @Update("UPDATE sub_account_bucket SET available_micros = #{availableMicros}, last_seq_no = #{lastSeqNo}, version = version + 1 WHERE id = #{id}")
    int updateAvailableAndSeq(@Param("id") Long id,
                              @Param("availableMicros") Long availableMicros,
                              @Param("lastSeqNo") Long lastSeqNo);

    @Select("SELECT COALESCE(SUM(available_micros), 0) FROM sub_account_bucket " +
            "WHERE advertiser_id = #{advertiserId} AND account_type = #{accountType}")
    long sumBucketAvailable(@Param("advertiserId") Long advertiserId, @Param("accountType") String accountType);
}
