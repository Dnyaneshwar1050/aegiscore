package com.aegiscore.aegiscore_resilience_control.consumer;

import com.aegiscore.aegiscore_resilience_control.service.AutonomousRcaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;

@Component
public class PoisonPillResilienceConsumer {

    private static final Logger log = LoggerFactory.getLogger(PoisonPillResilienceConsumer.class);

    private final ObjectMapper objectMapper;
    private final AutonomousRcaService autonomousRcaService;

    public PoisonPillResilienceConsumer(ObjectMapper objectMapper,
                                        AutonomousRcaService autonomousRcaService) {
        this.objectMapper = objectMapper;
        this.autonomousRcaService = autonomousRcaService;
    }

    @RetryableTopic(
            attempts = "3",
            backOff = @BackOff(delay = 1000, multiplier = 2.0),
            dltTopicSuffix = "-dlt",
            kafkaTemplate = "kafkaTemplate"
    )
    @KafkaListener(topics = "aegiscore.tx.commands", groupId = "aegiscore-resilience-group")
    public void monitorAndGuardCommand(
            String rawPayload,
            @Header(name = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic) {

        log.info("[RESILIENCE-GUARD] Inspecting message on topic={}", topic);

        // 1. Parse JSON (throws JacksonException if malformed poison pill)
        JsonNode node = objectMapper.readTree(rawPayload);

        // 2. Validate mandatory contract fields
        if (!node.hasNonNull("txId") || !node.hasNonNull("sourceAccountId")
                || !node.hasNonNull("targetAccountId") || !node.hasNonNull("amount")) {
            throw new IllegalArgumentException("MISSING_REQUIRED_FIELD in command payload");
        }

        // 3. Validate numeric amount > 0
        BigDecimal amount = new BigDecimal(node.get("amount").asString());
        if (amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("INVALID_AMOUNT: amount must be greater than 0, found=" + amount);
        }

        // 4. Optional chaos-testing hook: send domainMode="SIMULATE_FAULT" to test 3x backoff + DLT
        if (node.hasNonNull("domainMode") && "SIMULATE_FAULT".equalsIgnoreCase(node.get("domainMode").asString())) {
            throw new RuntimeException("SIMULATED_TRANSIENT_OUTAGE triggered for resilience verification");
        }

        log.info("[RESILIENCE-GUARD] Verified healthy command txId={}", node.get("txId").asString());
    }

    @DltHandler
    public void handlePoisonPillOnDlt(
            String rawPayload,
            @Header(name = KafkaHeaders.RECEIVED_TOPIC, required = false) String dltTopic,
            @Header(name = "X-Trace-Id", required = false) String xTraceId,
            @Header(name = KafkaHeaders.EXCEPTION_FQCN, required = false) String exceptionFqcn,
            @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String exceptionMessage) {

        log.warn("[DLT-LISTENER] Consumed poison-pill from topic={} X-Trace-Id={} exception={}",
                dltTopic, xTraceId, exceptionMessage);

        autonomousRcaService.diagnoseAndPersistDltEvent(
                rawPayload,
                xTraceId,
                exceptionFqcn,
                exceptionMessage
        );
    }
}