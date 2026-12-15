package com.adledger.application.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.entity.ReconDiff;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import com.adledger.infrastructure.web.TraceIdFilter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class BillingKafkaConsumers {

    private static final Logger log = LoggerFactory.getLogger(BillingKafkaConsumers.class);

    private final AccountLedgerService accountLedgerService;
    private final OutboxAndReconMapper reconMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AdLedgerProperties props;
    private final AdLedgerMetrics metrics;
    private final ObjectMapper objectMapper;

    public BillingKafkaConsumers(AccountLedgerService accountLedgerService,
                                 OutboxAndReconMapper reconMapper,
                                 KafkaTemplate<String, String> kafkaTemplate,
                                 AdLedgerProperties props,
                                 AdLedgerMetrics metrics,
                                 ObjectMapper objectMapper) {
        this.accountLedgerService = accountLedgerService;
        this.reconMapper = reconMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    /**
     * V3 Micro-Batch Consumer with MANUAL_IMMEDIATE ACK + Poison-Pill DLT Routing + MDC TraceId Restoration:
     * Commits Kafka offset strictly AFTER DB micro-batch transactions commit.
     */
    @KafkaListener(
            topics = "${adledger.kafka.billing-topic}",
            groupId = "ad-ledger-v3-microbatch-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeMicroBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records == null || records.isEmpty()) {
            ack.acknowledge();
            return;
        }
        Map<Long, List<BillingMessagePayload>> groupedByAdv = new LinkedHashMap<>();
        for (ConsumerRecord<String, String> rec : records) {
            restoreTraceMdc(rec);
            try {
                BillingMessagePayload payload = objectMapper.readValue(rec.value(), BillingMessagePayload.class);
                if (payload.eventId() == null || payload.rawCostMicros() <= 0) {
                    throw new IllegalArgumentException("Invalid billing payload fields");
                }
                groupedByAdv.computeIfAbsent(payload.advertiserId(), k -> new ArrayList<>()).add(payload);
            } catch (Exception poisonEx) {
                // Isolate malformed/poison record directly into Dead-Letter Topic without blocking healthy financial records in the batch
                log.warn("Routing malformed billing record on partition {} offset {} to DLT: {}",
                        rec.partition(), rec.offset(), poisonEx.getMessage());
                kafkaTemplate.send(props.getKafka().getBillingDltTopic(), rec.key(), rec.value());
            }
        }
        try {
            for (Map.Entry<Long, List<BillingMessagePayload>> entry : groupedByAdv.entrySet()) {
                accountLedgerService.settleAsyncMicroBatchForAdvertiser(entry.getKey(), entry.getValue());
            }
            ack.acknowledge();
        } finally {
            MDC.remove(TraceIdFilter.MDC_TRACE_KEY);
        }
    }

    /**
     * V2 Single-Record Consumer with MANUAL_IMMEDIATE ACK & DefaultErrorHandler -> DLT fallback.
     */
    @KafkaListener(
            topics = "${adledger.kafka.billing-single-topic}",
            groupId = "ad-ledger-v2-single-group",
            containerFactory = "singleKafkaListenerContainerFactory"
    )
    public void consumeSingleRecord(ConsumerRecord<String, String> rec, Acknowledgment ack) throws Exception {
        restoreTraceMdc(rec);
        try {
            BillingMessagePayload payload = objectMapper.readValue(rec.value(), BillingMessagePayload.class);
            if (payload.eventId() == null || payload.rawCostMicros() <= 0) {
                throw new IllegalArgumentException("Invalid single billing payload");
            }
            accountLedgerService.settleAsyncMicroBatchForAdvertiser(payload.advertiserId(), List.of(payload));
            ack.acknowledge();
        } finally {
            MDC.remove(TraceIdFilter.MDC_TRACE_KEY);
        }
    }

    /**
     * Dead-Letter Queue (.DLT) Consumer:
     * Captures unrecoverable poison-pill billing records and persists them as MANUAL_REVIEW tickets in recon_diff.
     */
    @KafkaListener(
            topics = "${adledger.kafka.billing-dlt-topic}",
            groupId = "ad-ledger-dlt-group",
            containerFactory = "singleKafkaListenerContainerFactory"
    )
    public void consumeDeadLetter(ConsumerRecord<String, String> rec, Acknowledgment ack) {
        String raw = rec.value() != null ? rec.value() : "";
        String snippet = raw.length() > 450 ? raw.substring(0, 450) : raw;
        long advId = 0L;
        if (rec.key() != null) {
            try {
                advId = Long.parseLong(rec.key());
            } catch (NumberFormatException ignored) {
            }
        }
        ReconDiff dltTicket = new ReconDiff();
        dltTicket.setBatchNo("DLT-" + LocalDate.now());
        dltTicket.setBizDate(LocalDate.now());
        dltTicket.setAdvertiserId(advId);
        dltTicket.setCampaignId(0L);
        dltTicket.setDiffType("KAFKA_DLT_POISON");
        dltTicket.setExpectedMicros(0L);
        dltTicket.setActualMicros(0L);
        dltTicket.setDiffMicros(0L);
        dltTicket.setRepairStatus("MANUAL_REVIEW");
        dltTicket.setDetail("DLT isolated payload: " + snippet);
        reconMapper.insertReconDiff(dltTicket);
        metrics.recordDltPoisonIsolated();
        ack.acknowledge();
    }

    private static void restoreTraceMdc(ConsumerRecord<String, String> rec) {
        Header h = rec.headers().lastHeader(TraceIdFilter.TRACE_HEADER);
        if (h != null && h.value() != null) {
            MDC.put(TraceIdFilter.MDC_TRACE_KEY, new String(h.value(), StandardCharsets.UTF_8));
        }
    }
}
