package com.aegiscore.aegiscore_risk_charging.consumer;

import com.aegiscore.aegiscore_risk_charging.service.RiskAndChargingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class RiskCommandConsumer {

    private static final Logger log = LoggerFactory.getLogger(RiskCommandConsumer.class);
    private static final String OUTPUT_TOPIC = "aegiscore.tx.risk-evaluated";

    private final RiskAndChargingService riskService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public RiskCommandConsumer(RiskAndChargingService riskService,
                               KafkaTemplate<String, String> kafkaTemplate,
                               ObjectMapper objectMapper) {
        this.riskService = riskService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "aegiscore.tx.commands", groupId = "aegiscore-risk-group")
    public void onTransactionCommand(String rawJson) {
        try {
            JsonNode node = objectMapper.readTree(rawJson);
            String txId = node.get("txId").asString();
            String traceId = node.get("traceId").asString();
            String domainMode = node.get("domainMode").asString();
            String sourceAccountId = node.get("sourceAccountId").asString();
            String targetAccountId = node.get("targetAccountId").asString();
            BigDecimal amount = new BigDecimal(node.get("amount").asString());
            String currency = node.get("currency").asString();

            RiskAndChargingService.RiskDecision decision =
                    riskService.evaluate(sourceAccountId, domainMode, amount);

            Map<String, Object> resultEvent = new LinkedHashMap<>();
            resultEvent.put("txId", txId);
            resultEvent.put("traceId", traceId);
            resultEvent.put("domainMode", domainMode);
            resultEvent.put("sourceAccountId", sourceAccountId);
            resultEvent.put("targetAccountId", targetAccountId);
            resultEvent.put("amount", amount);
            resultEvent.put("feeAmount", decision.feeAmount());
            resultEvent.put("currency", currency);
            resultEvent.put("riskStatus", decision.approved() ? "RISK_APPROVED" : "RISK_REJECTED");
            resultEvent.put("riskReason", decision.reason());

            String outJson = objectMapper.writeValueAsString(resultEvent);
            kafkaTemplate.send(OUTPUT_TOPIC, sourceAccountId, outJson).get();

            log.info("[RISK-CHARGING] txId={} traceId={} status={} fee={} reason={}",
                    txId, traceId, resultEvent.get("riskStatus"), decision.feeAmount(), decision.reason());
        } catch (Exception e) {
            log.error("[RISK-CHARGING] Failed to process command payload={}", rawJson, e);
        }
    }
}