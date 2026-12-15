package com.adledger.application.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.adledger.application.account.AccountLedgerService;
import com.adledger.application.billing.BillingMessagePayload;
import com.adledger.application.metrics.AdLedgerMetrics;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.domain.entity.ReconDiff;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import com.adledger.infrastructure.web.TraceIdFilter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.DuplicateKeyException;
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
import java.util.concurrent.TimeUnit;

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
     * V3/V4 Partition-Striped Group-Commit Consumer with MANUAL_IMMEDIATE ACK + Reliable DLT Isolation:
     * - Groups poll records by physical Kafka partition so each partition locks ONLY its dedicated platform bucket (0..7)
     * - Synchronous DLT publish with local Outbox fallback guarantees zero silent drop of poison records before ACK
     * - Commits Kafka offset strictly AFTER DB micro-batch transactions commit.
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
        Map<Integer, List<BillingMessagePayload>> byPartition = new LinkedHashMap<>();
        for (ConsumerRecord<String, String> rec : records) {
            restoreTraceMdc(rec);
            try {
                BillingMessagePayload payload = objectMapper.readValue(rec.value(), BillingMessagePayload.class);
                if (payload.eventId() == null || payload.rawCostMicros() <= 0) {
                    throw new IllegalArgumentException("Invalid billing payload fields");
                }
                byPartition.computeIfAbsent(rec.partition(), k -> new ArrayList<>()).add(payload);
            } catch (Exception poisonEx) {
                log.warn("Routing malformed billing record on partition {} offset {} to DLT: {}",
                        rec.partition(), rec.offset(), poisonEx.getMessage());
                routePoisonToDltReliably(rec);
            }
        }
        try {
            for (Map.Entry<Integer, List<BillingMessagePayload>> entry : byPartition.entrySet()) {
                accountLedgerService.settleAsyncPartitionBatch(entry.getKey(), entry.getValue());
            }
            ack.acknowledge();
        } finally {
            MDC.remove(TraceIdFilter.MDC_TRACE_KEY);
        }
    }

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

    @KafkaListener(
            topics = "${adledger.kafka.billing-dlt-topic}",
            groupId = "ad-ledger-dlt-auditor-group"
    )
    public void consumeDeadLetterRecord(ConsumerRecord<String, String> dltRecord) {
        long advId = 0L;
        if (dltRecord.key() != null) {
            try {
                advId = Long.parseLong(dltRecord.key());
            } catch (NumberFormatException ignored) {
            }
        }
        String raw = dltRecord.value() != null ? dltRecord.value() : "";
        String detail = "DLT poison message (P" + dltRecord.partition() + "@" + dltRecord.offset() + ") isolated: "
                + (raw.length() > 400 ? raw.substring(0, 400) : raw);
        if (reconMapper.countReconDiffByTypeAndDetail("KAFKA_DLT_POISON", detail) > 0) {
            return;
        }
        metrics.recordDltPoisonIsolated();
        ReconDiff ticket = new ReconDiff();
        ticket.setBatchNo("DLT-" + LocalDate.now());
        ticket.setBizDate(LocalDate.now());
        ticket.setAdvertiserId(advId);
        ticket.setCampaignId(0L);
        ticket.setDiffType("KAFKA_DLT_POISON");
        ticket.setExpectedMicros(0L);
        ticket.setActualMicros(0L);
        ticket.setDiffMicros(0L);
        ticket.setRepairStatus("MANUAL_REVIEW");
        ticket.setDetail(detail);
        reconMapper.insertReconDiff(ticket);
    }

    private void routePoisonToDltReliably(ConsumerRecord<String, String> rec) {
        String dltTopic = props.getKafka().getBillingDltTopic();
        String key = rec.key() != null ? rec.key() : "0";
        String val = rec.value() != null ? rec.value() : "";
        try {
            kafkaTemplate.send(dltTopic, key, val).get(3, TimeUnit.SECONDS);
        } catch (Exception dltEx) {
            try {
                OutboxEvent outbox = new OutboxEvent();
                outbox.setEventKey("DLT_FALLBACK:P" + rec.partition() + ":O" + rec.offset());
                outbox.setTopic(dltTopic);
                outbox.setShardingKey(key);
                outbox.setPayload(val);
                outbox.setStatus("PENDING");
                outbox.setRetryCount(0);
                reconMapper.insertOutbox(outbox);
            } catch (DuplicateKeyException ignored) {
            }
        }
    }

    private static void restoreTraceMdc(ConsumerRecord<String, String> rec) {
        Header h = rec.headers().lastHeader(TraceIdFilter.TRACE_HEADER);
        if (h != null && h.value() != null) {
            MDC.put(TraceIdFilter.MDC_TRACE_KEY, new String(h.value(), StandardCharsets.UTF_8));
        }
    }
}
