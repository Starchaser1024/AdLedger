package com.adledger.application.bucket;

import com.adledger.domain.AccountType;
import com.adledger.domain.entity.SubAccount;
import com.adledger.domain.entity.SubAccountBucket;
import com.adledger.infrastructure.mapper.SubAccountBucketMapper;
import com.adledger.infrastructure.mapper.SubAccountMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/**
 * Super-Hotspot Brand Advertiser Sub-Account Physical Bucketing & Dynamic Cross-Bucket Rebalancer:
 * Splits a hotspot advertiser's single sub_account row into N physical bucket rows (bucket_0 .. bucket_{N-1})
 * bound 1:1 to parallel settlement workers, eliminating single-row InnoDB lock serialization.
 * When skewed traffic depletes one bucket while sibling buckets still hold funds, performs deadlock-free
 * ordered-PK cross-bucket rebalancing!
 */
@Service
public class HotAccountBucketService {

    public record BucketDeductOutcome(boolean success, int bucketIdx, long deductedMicros, boolean rebalancedFromSibling) {}

    private final TransactionTemplate txTemplate;
    private final SubAccountMapper subAccountMapper;
    private final SubAccountBucketMapper bucketMapper;

    public HotAccountBucketService(TransactionTemplate txTemplate,
                                   SubAccountMapper subAccountMapper,
                                   SubAccountBucketMapper bucketMapper) {
        this.txTemplate = txTemplate;
        this.subAccountMapper = subAccountMapper;
        this.bucketMapper = bucketMapper;
    }

    public List<SubAccountBucket> initializeBuckets(long advertiserId, AccountType type, int bucketCount) {
        if (bucketCount < 2 || bucketCount > 64) {
            throw new IllegalArgumentException("bucketCount must be between 2 and 64");
        }
        txTemplate.executeWithoutResult(status -> {
            List<SubAccountBucket> existing = bucketMapper.findByAdvertiserAndType(advertiserId, type.name());
            if (!existing.isEmpty()) {
                return;
            }
            SubAccount master = subAccountMapper.findByAdvertiserAndType(advertiserId, type.name());
            if (master == null) {
                throw new IllegalArgumentException("SubAccount not found for advertiser " + advertiserId);
            }
            long total = master.getAvailableMicros();
            long baseShare = total / bucketCount;
            long remainder = total % bucketCount;

            for (int i = 0; i < bucketCount; i++) {
                SubAccountBucket b = new SubAccountBucket();
                b.setAdvertiserId(advertiserId);
                b.setAccountType(type.name());
                b.setBucketIdx(i);
                b.setAvailableMicros(baseShare + (i == 0 ? remainder : 0L));
                bucketMapper.insert(b);
            }
        });
        return bucketMapper.findByAdvertiserAndType(advertiserId, type.name());
    }

    public BucketDeductOutcome deductFromBucketWithAutoRebalance(long advertiserId, AccountType type,
                                                                 int bucketIdx, long costMicros) {
        // Fast path: lock ONLY this partition's dedicated physical bucket row (zero contention with other 7 buckets!)
        Boolean fastOk = txTemplate.execute(status -> {
            SubAccountBucket b = bucketMapper.lockSingleBucket(advertiserId, type.name(), bucketIdx);
            if (b == null) {
                throw new IllegalStateException("Bucket not initialized");
            }
            if (b.getAvailableMicros() >= costMicros) {
                bucketMapper.updateAvailable(b.getId(), b.getAvailableMicros() - costMicros);
                return true;
            }
            return false;
        });

        if (Boolean.TRUE.equals(fastOk)) {
            return new BucketDeductOutcome(true, bucketIdx, costMicros, false);
        }

        // Slow path: skewed traffic depleted bucketIdx -> steal/rebalance half of richest sibling bucket's funds
        // using ascending PK lock ordering (ORDER BY id ASC FOR UPDATE) to guarantee zero deadlocks!
        for (int attempt = 0; attempt < 4; attempt++) {
            SubAccountBucket candidateDonor = bucketMapper.findRichestDonorBucket(advertiserId, type.name(), bucketIdx);
            if (candidateDonor == null) {
                return new BucketDeductOutcome(false, bucketIdx, 0L, false);
            }
            Boolean rebalancedAndDeducted = txTemplate.execute(status -> {
                SubAccountBucket targetPreview = bucketMapper.findByAdvertiserAndType(advertiserId, type.name())
                        .stream()
                        .filter(x -> x.getBucketIdx() == bucketIdx)
                        .findFirst()
                        .orElseThrow();
                List<SubAccountBucket> lockedPair = bucketMapper.lockBucketPairOrdered(candidateDonor.getId(), targetPreview.getId());
                SubAccountBucket donor = lockedPair.stream().filter(x -> x.getId().equals(candidateDonor.getId())).findFirst().orElseThrow();
                SubAccountBucket needy = lockedPair.stream().filter(x -> x.getId().equals(targetPreview.getId())).findFirst().orElseThrow();

                if (needy.getAvailableMicros() >= costMicros) {
                    bucketMapper.updateAvailable(needy.getId(), needy.getAvailableMicros() - costMicros);
                    return true;
                }

                long deficit = costMicros - needy.getAvailableMicros();
                if (donor.getAvailableMicros() < deficit) {
                    return false; // Retry next richest donor
                }
                // Transfer max(deficit, donor.available / 2) to amortize rebalance transactions
                long transfer = Math.max(deficit, donor.getAvailableMicros() / 2);
                transfer = Math.min(transfer, donor.getAvailableMicros());

                bucketMapper.updateAvailable(donor.getId(), donor.getAvailableMicros() - transfer);
                bucketMapper.updateAvailable(needy.getId(), needy.getAvailableMicros() + transfer - costMicros);
                return true;
            });

            if (Boolean.TRUE.equals(rebalancedAndDeducted)) {
                return new BucketDeductOutcome(true, bucketIdx, costMicros, true);
            }
        }

        return new BucketDeductOutcome(false, bucketIdx, 0L, false);
    }

    public long getTotalBucketBalance(long advertiserId, AccountType type) {
        return bucketMapper.sumBucketAvailable(advertiserId, type.name());
    }
}
