package com.aegiscore.aegiscore_risk_charging.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;

@Service
public class RiskAndChargingService {

    private static final BigDecimal MAX_SINGLE_TX_LIMIT = new BigDecimal("50000.00");
    private static final long MAX_TX_PER_MINUTE = 5L;

    private final StringRedisTemplate redisTemplate;

    public RiskAndChargingService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public record RiskDecision(
            boolean approved,
            BigDecimal feeAmount,
            String reason
    ) {}

    public RiskDecision evaluate(String sourceAccountId, String domainMode, BigDecimal amount) {
        String velocityKey = "aegiscore:risk:vel:" + sourceAccountId;
        Long txCount = redisTemplate.opsForValue().increment(velocityKey);
        if (txCount != null && txCount == 1L) {
            redisTemplate.expire(velocityKey, Duration.ofSeconds(60));
        }
        if (txCount != null && txCount > MAX_TX_PER_MINUTE) {
            return new RiskDecision(false, BigDecimal.ZERO, "FRAUD_VELOCITY_EXCEEDED (>5 tx/min)");
        }

        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            return new RiskDecision(false, BigDecimal.ZERO, "INVALID_ZERO_OR_NEGATIVE_AMOUNT");
        }
        if (amount.compareTo(MAX_SINGLE_TX_LIMIT) > 0) {
            return new RiskDecision(false, BigDecimal.ZERO, "HIGH_VALUE_RISK_LIMIT_EXCEEDED (>50000 INR)");
        }

        BigDecimal fee = "TELECOM_CHARGING".equalsIgnoreCase(domainMode)
                ? BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP)
                : amount.multiply(new BigDecimal("0.015")).setScale(4, RoundingMode.HALF_UP);

        return new RiskDecision(true, fee, "APPROVED");
    }
}