package com.adledger.infrastructure.outbox;

import com.adledger.domain.entity.OutboxEvent;
import com.adledger.infrastructure.mapper.OutboxAndReconMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxRelayScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayScheduler.class);

    private final OutboxAndReconMapper outboxMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxRelayScheduler(OutboxAndReconMapper outboxMapper,
                                KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxMapper = outboxMapper;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 2000L)
    public void relayPendingOutbox() {
        List<OutboxEvent> pending = outboxMapper.findPendingOutbox(100);
        for (OutboxEvent ev : pending) {
            try {
                kafkaTemplate.send(ev.getTopic(), ev.getShardingKey(), ev.getPayload()).get(3, TimeUnit.SECONDS);
                outboxMapper.markOutboxSent(ev.getId());
            } catch (Exception ex) {
                int backoffSec = 1 << Math.min(ev.getRetryCount() + 1, 6);
                outboxMapper.markOutboxRetry(ev.getId(), LocalDateTime.now().plusSeconds(backoffSec));
                log.warn("Outbox event {} relay failed, scheduled retry in {}s", ev.getEventKey(), backoffSec);
            }
        }
    }
}
