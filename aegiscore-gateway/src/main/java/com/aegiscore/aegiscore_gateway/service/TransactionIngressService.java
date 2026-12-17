package com.aegiscore.aegiscore_gateway.service;

import com.aegiscore.aegiscore_gateway.domain.EventStoreEntity;
import com.aegiscore.aegiscore_gateway.domain.OutboxEventEntity;
import com.aegiscore.aegiscore_gateway.repository.EventStoreRepository;
import com.aegiscore.aegiscore_gateway.repository.OutboxEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class TransactionIngressService {

    private final EventStoreRepository eventStoreRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    public TransactionIngressService(EventStoreRepository eventStoreRepository,
                                     OutboxEventRepository outboxEventRepository,
                                     ObjectMapper objectMapper) {
        this.eventStoreRepository = eventStoreRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void writeEventAndOutbox(UUID txId,
                                    String traceId,
                                    String domainMode,
                                    String sourceAccountId,
                                    String targetAccountId,
                                    BigDecimal amount,
                                    String currency,
                                    String networkToken) {
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("txId", txId.toString());
            payload.put("traceId", traceId);
            payload.put("domainMode", domainMode);
            payload.put("sourceAccountId", sourceAccountId);
            payload.put("targetAccountId", targetAccountId);
            payload.put("amount", amount);
            payload.put("currency", currency);
            payload.put("networkToken", networkToken);

            String jsonPayload = objectMapper.writeValueAsString(payload);

            eventStoreRepository.save(new EventStoreEntity(
                    txId,
                    sourceAccountId,
                    "TRANSACTION_INITIATED",
                    jsonPayload,
                    Instant.now()
            ));

            outboxEventRepository.save(new OutboxEventEntity(
                    txId,
                    sourceAccountId, // Partition key preserves per-account ordering in Kafka
                    jsonPayload,
                    false
            ));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize transaction command", e);
        }
    }
}