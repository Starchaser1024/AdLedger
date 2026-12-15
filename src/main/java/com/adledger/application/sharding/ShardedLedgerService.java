package com.adledger.application.sharding;

import com.adledger.domain.BillingEventStatus;
import com.adledger.domain.entity.BillingEvent;
import com.adledger.domain.entity.LedgerEntry;
import com.adledger.infrastructure.mapper.ShardedLedgerMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.util.List;

/**
 * Genetic 4-Shard Dual-Dimension Routing Service:
 * - Dimension 1 (Advertiser Portal / Billing Statement): routes by advertiserId -> shard = (advertiserId & 3)
 * - Dimension 2 (Anti-Fraud / Customer Support Ticket): routes purely by genetic eventId -> shard = extractGene(eventId) & 3
 * Both dimensions hit the EXACT same physical table in O(1) with ZERO cross-shard broadcast queries!
 */
@Service
public class ShardedLedgerService {

    public static final int SHARD_COUNT = 4;

    public record ShardedWriteResult(String geneticEventId, String geneticEntryNo, int physicalShard) {}

    private final GeneticSnowflakeIdGenerator idGenerator;
    private final ShardedLedgerMapper shardedMapper;
    private final TransactionTemplate txTemplate;

    public ShardedLedgerService(GeneticSnowflakeIdGenerator idGenerator,
                                ShardedLedgerMapper shardedMapper,
                                TransactionTemplate txTemplate) {
        this.idGenerator = idGenerator;
        this.shardedMapper = shardedMapper;
        this.txTemplate = txTemplate;
    }

    public ShardedWriteResult persistGeneticShardedBilling(long advertiserId, long campaignId,
                                                           long subAccountId, String accountType,
                                                           long costMicros, long beforeMicros,
                                                           long afterMicros, long seqNo) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByAdvertiser(advertiserId, SHARD_COUNT));
        String geneticEventId = idGenerator.nextGeneticEventNo("GEV", advertiserId);
        String geneticEntryNo = idGenerator.nextGeneticEventNo("GLE", advertiserId);

        txTemplate.executeWithoutResult(status -> {
            BillingEvent ev = new BillingEvent();
            ev.setEventId(geneticEventId);
            ev.setAdvertiserId(advertiserId);
            ev.setCampaignId(campaignId);
            ev.setBizDate(LocalDate.now());
            ev.setEventType("CLICK");
            ev.setRawCostMicros(costMicros);
            ev.setAdvertiserChargedMicros(costMicros);
            ev.setGrantDeductedMicros("GRANT".equals(accountType) ? costMicros : 0L);
            ev.setCashDeductedMicros("CASH".equals(accountType) ? costMicros : 0L);
            ev.setPlatformCompMicros(0L);
            ev.setStatus(BillingEventStatus.SETTLED.name());
            shardedMapper.insertShardedBillingEvent(shard, ev);

            LedgerEntry entry = new LedgerEntry();
            entry.setEntryNo(geneticEntryNo);
            entry.setAdvertiserId(advertiserId);
            entry.setSubAccountId(subAccountId);
            entry.setAccountType(accountType);
            entry.setBizType("AD_DEDUCT");
            entry.setRefId(geneticEventId);
            entry.setDirection("DEBIT");
            entry.setAmountMicros(costMicros);
            entry.setBeforeMicros(beforeMicros);
            entry.setAfterMicros(afterMicros);
            entry.setSeqNo(seqNo);
            entry.setRemark("Genetic sharded deduction on shard_" + shard);
            shardedMapper.insertShardedLedgerEntry(shard, entry);
        });

        return new ShardedWriteResult(geneticEventId, geneticEntryNo, shard);
    }

    /**
     * O(1) Single-Shard lookup using ONLY eventId (zero advertiserId parameter, zero UNION ALL scatter-gather!).
     */
    public BillingEvent findByEventIdOnly(String geneticEventId) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByGeneticEventNo(geneticEventId, SHARD_COUNT));
        return shardedMapper.findShardedBillingEventByEventId(shard, geneticEventId);
    }

    public boolean reverseByEventIdOnly(String geneticEventId, String reason) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByGeneticEventNo(geneticEventId, SHARD_COUNT));
        return shardedMapper.markShardedEventRefunded(shard, geneticEventId, reason) > 0;
    }

    public List<LedgerEntry> queryByAdvertiserCursor(long advertiserId, Long cursorId, int limit) {
        int shard = validateShard(GeneticSnowflakeIdGenerator.routeShardByAdvertiser(advertiserId, SHARD_COUNT));
        return shardedMapper.queryShardedLedgerByCursor(shard, advertiserId, cursorId, Math.min(Math.max(limit, 1), 500));
    }

    private static int validateShard(int shard) {
        if (shard < 0 || shard >= SHARD_COUNT) {
            throw new IllegalArgumentException("Invalid shard index: " + shard);
        }
        return shard;
    }
}
