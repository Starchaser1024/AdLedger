package com.adledger.infrastructure.outbox;

import com.adledger.application.sharding.GeneticSnowflakeIdGenerator;
import com.adledger.domain.entity.OutboxEvent;
import com.adledger.infrastructure.config.AdLedgerProperties;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxRelayScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayScheduler.class);

    private final TransactionTemplate txTemplate;
    private final OutboxAndReconMapper outboxMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AdLedgerProperties props;

    public OutboxRelayScheduler(TransactionTemplate txTemplate,
                                OutboxAndReconMapper outboxMapper,
                                KafkaTemplate<String, String> kafkaTemplate,
                                AdLedgerProperties props) {
        this.txTemplate = txTemplate;
        this.outboxMapper = outboxMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
    }

    /**
     * Multi-node safe Outbox relayer:
     * Claims up to 100 PENDING rows atomically using MySQL 8.0 `FOR UPDATE SKIP LOCKED` -> transitions to PROCESSING,
     * releases DB connection immediately before network I/O, and forwards with Co-Sharded Kafka partition alignment.
     */
    @Scheduled(fixedDelay = 2000L)
    public int relayPendingOutbox() {
        List<OutboxEvent> claimed = txTemplate.execute(status -> {
            List<OutboxEvent> rows = outboxMapper.lockClaimableOutboxSkipLocked(100);
            if (rows == null || rows.isEmpty()) {
                return List.of();
            }
            List<Long> ids = rows.stream().map(OutboxEvent::getId).toList();
            outboxMapper.markOutboxProcessingBatch(ids);
            return rows;
        });

        if (claimed == null || claimed.isEmpty()) {
            return 0;
        }

        int sent = 0;
        for (OutboxEvent ev : claimed) {
            try {
                ProducerRecord<String, String> record = buildCoShardedRecord(ev);
                kafkaTemplate.send(record).get(3, TimeUnit.SECONDS);
                outboxMapper.markOutboxSent(ev.getId());
                sent++;
            } catch (Exception ex) {
                int backoffSec = 1 << Math.min(ev.getRetryCount() + 1, 6);
                outboxMapper.markOutboxRetry(ev.getId(), LocalDateTime.now().plusSeconds(backoffSec));
                log.warn("Outbox event {} relay failed, scheduled retry in {}s", ev.getEventKey(), backoffSec);
            }
        }
        return sent;
    }

    private ProducerRecord<String, String> buildCoShardedRecord(OutboxEvent ev) {
        String topic = ev.getTopic();
        if (props.getKafka().getBillingTopic().equals(topic) || props.getKafka().getBillingSingleTopic().equals(topic)) {
            try {
                long advId = Long.parseLong(ev.getShardingKey());
                int partition = GeneticSnowflakeIdGenerator.coShardedKafkaPartition(advId, props.getKafka().getPartitions());
                return new ProducerRecord<>(topic, partition, ev.getShardingKey(), ev.getPayload());
            } catch (NumberFormatException ignored) {
            }
        }
        return new ProducerRecord<>(topic, ev.getShardingKey(), ev.getPayload());
    }
}
