package com.aegiscore.aegiscore_gateway.service;

import com.aegiscore.aegiscore_gateway.domain.OutboxEventEntity;
import com.aegiscore.aegiscore_gateway.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class OutboxPollerService {

    private static final Logger log = LoggerFactory.getLogger(OutboxPollerService.class);
    private static final String TOPIC = "aegiscore.tx.commands";

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPollerService(OutboxEventRepository outboxEventRepository,
                               KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 100)
    @Transactional
    public void pollAndPublish() {
        List<OutboxEventEntity> unpublished = outboxEventRepository.findTop100ByPublishedFalse();
        for (OutboxEventEntity row : unpublished) {
            try {
                kafkaTemplate.send(TOPIC, row.getPartitionKey(), row.getPayload()).get();
                row.setPublished(true);
                outboxEventRepository.save(row);
                log.info("[OUTBOX] Published to Kafka topic={} key={} eventId={}",
                        TOPIC, row.getPartitionKey(), row.getEventId());
            } catch (Exception ex) {
                log.error("[OUTBOX] Kafka unavailable, will retry eventId={}", row.getEventId(), ex);
                break; // Maintain strict partition ordering
            }
        }
    }
}