package com.adledger.application.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class BillingKafkaConsumers {

    private static final Logger log = LoggerFactory.getLogger(BillingKafkaConsumers.class);

    private final AccountLedgerService accountLedgerService;
    private final ObjectMapper objectMapper;

    public BillingKafkaConsumers(AccountLedgerService accountLedgerService,
                                 ObjectMapper objectMapper) {
        this.accountLedgerService = accountLedgerService;
        this.objectMapper = objectMapper;
    }

    /**
     * V3 Micro-Batch Consumer:
     * Polls up to 200 Kafka records at once, groups by advertiserId (preserving partition order),
     * and merges N click/impression deductions into 1 DB transaction + 1 balance row update + 1 multi-row batch insert.
     */
    @KafkaListener(
            topics = "${adledger.kafka.billing-topic}",
            groupId = "ad-ledger-v3-microbatch-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeMicroBatch(List<String> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        Map<Long, List<BillingMessagePayload>> groupedByAdv = new LinkedHashMap<>();
        for (String raw : messages) {
            try {
                BillingMessagePayload payload = objectMapper.readValue(raw, BillingMessagePayload.class);
                groupedByAdv.computeIfAbsent(payload.advertiserId(), k -> new ArrayList<>()).add(payload);
            } catch (Exception e) {
                log.error("Failed to parse micro-batch billing payload: {}", raw, e);
            }
        }
        for (Map.Entry<Long, List<BillingMessagePayload>> entry : groupedByAdv.entrySet()) {
            accountLedgerService.settleAsyncMicroBatchForAdvertiser(entry.getKey(), entry.getValue());
        }
    }

    /**
     * V2 Single-Record Consumer (for evolutionary benchmark comparison against V3 Micro-Batching):
     * Executes 1 DB transaction per Kafka billing record.
     */
    @KafkaListener(
            topics = "${adledger.kafka.billing-single-topic}",
            groupId = "ad-ledger-v2-single-group",
            containerFactory = "singleKafkaListenerContainerFactory"
    )
    public void consumeSingleRecord(String raw) {
        try {
            BillingMessagePayload payload = objectMapper.readValue(raw, BillingMessagePayload.class);
            accountLedgerService.settleAsyncMicroBatchForAdvertiser(payload.advertiserId(), List.of(payload));
        } catch (Exception e) {
            log.error("Failed to parse single billing payload: {}", raw, e);
        }
    }
}
