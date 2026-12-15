package com.adledger.infrastructure.mapper;

import com.adledger.domain.entity.LedgerEntry;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface LedgerEntryMapper {

    int insert(LedgerEntry entry);

    int batchInsert(@Param("entries") List<LedgerEntry> entries);

    @Select("SELECT * FROM ledger_entry WHERE entry_no = #{entryNo}")
    LedgerEntry findByEntryNo(@Param("entryNo") String entryNo);

    List<LedgerEntry> queryByCursor(@Param("advertiserId") Long advertiserId,
                                    @Param("cursorId") Long cursorId,
                                    @Param("limit") int limit);

    @Select("SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_micros ELSE -amount_micros END), 0) " +
            "FROM ledger_entry WHERE sub_account_id = #{subAccountId} AND account_type IN ('CASH', 'GRANT')")
    long sumNetAvailableFlowBySubAccount(@Param("subAccountId") Long subAccountId);

    @Select("SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_micros ELSE -amount_micros END), 0) " +
            "FROM ledger_entry WHERE sub_account_id = #{subAccountId} AND account_type = 'FROZEN'")
    long sumNetFrozenFlowBySubAccount(@Param("subAccountId") Long subAccountId);

    @Select("SELECT COALESCE(SUM(CASE WHEN account_type = 'PLATFORM_REVENUE' THEN " +
            "(CASE WHEN direction = 'CREDIT' THEN amount_micros ELSE -amount_micros END) " +
            "ELSE (CASE WHEN direction = 'DEBIT' THEN amount_micros ELSE -amount_micros END) END), 0) " +
            "FROM ledger_entry WHERE advertiser_id = 0 AND account_type = #{accountType}")
    long sumNetPlatformFlowByType(@Param("accountType") String accountType);
}
