package com.aegiscore.aegiscore_saga_ledger.consumer;

import com.aegiscore.aegiscore_saga_ledger.service.SagaLedgerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.UUID;

@Component
public class RiskEvaluatedConsumer {

    private static final Logger log = LoggerFactory.getLogger(RiskEvaluatedConsumer.class);

    private final SagaLedgerService sagaLedgerService;
    private final ObjectMapper objectMapper;

    public RiskEvaluatedConsumer(SagaLedgerService sagaLedgerService, ObjectMapper objectMapper) {
        this.sagaLedgerService = sagaLedgerService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "aegiscore.tx.risk-evaluated", groupId = "aegiscore-ledger-group")
    public void onRiskEvaluated(String rawJson) {
        try {
            JsonNode node = objectMapper.readTree(rawJson);
            sagaLedgerService.processRiskEvaluatedEvent(
                    UUID.fromString(node.get("txId").asString()),
                    node.get("traceId").asString(),
                    node.get("sourceAccountId").asString(),
                    node.get("targetAccountId").asString(),
                    new BigDecimal(node.get("amount").asString()),
                    new BigDecimal(node.get("feeAmount").asString()),
                    node.get("currency").asString(),
                    node.get("riskStatus").asString(),
                    node.get("riskReason").asString()
            );
        } catch (Exception e) {
            log.error("[SAGA-LEDGER] Failed to process risk-evaluated event={}", rawJson, e);
        }
    }
}