package com.aegiscore.aegiscore_gateway.controller;

import com.aegiscore.aegiscore_gateway.service.IdempotencyService;
import com.aegiscore.aegiscore_gateway.service.TransactionIngressService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/transactions")
@CrossOrigin(origins = "*")
public class PaymentGatewayController {

    private static final Logger log = LoggerFactory.getLogger(PaymentGatewayController.class);

    private final IdempotencyService idempotencyService;
    private final TransactionIngressService ingressService;

    public PaymentGatewayController(IdempotencyService idempotencyService,
                                    TransactionIngressService ingressService) {
        this.idempotencyService = idempotencyService;
        this.ingressService = ingressService;
    }

    public record TransactionCommandRequest(
            String domainMode,
            String sourceAccountId,
            String targetAccountId,
            BigDecimal amount,
            String currency,
            String networkToken,
            String maskedPan
    ) {}

    @PostMapping
    @SuppressWarnings("rawtypes")
    public ResponseEntity createTransaction(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceIdHeader,
            @RequestBody TransactionCommandRequest request) {

        UUID txId = UUID.randomUUID();
        String traceId = (traceIdHeader != null && !traceIdHeader.isBlank())
                ? traceIdHeader
                : "trc-" + UUID.randomUUID().toString().substring(0, 8);

        if (!idempotencyService.acquireLock(idempotencyKey, txId.toString())) {
            log.warn("[IDEMPOTENCY] Duplicate blocked | key={} traceId={}", idempotencyKey, traceId);
            return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                    "status", "DUPLICATE_BLOCKED",
                    "idempotencyKey", idempotencyKey,
                    "traceId", traceId
            ));
        }

        String mode = request.domainMode() != null ? request.domainMode() : "MASTERCARD";
        String currency = request.currency() != null ? request.currency() : "INR";
        String token = request.networkToken() != null ? request.networkToken() : "tok_account_transfer";
        String masked = request.maskedPan() != null ? request.maskedPan() : "N/A";

        ingressService.writeEventAndOutbox(
                txId,
                traceId,
                mode,
                request.sourceAccountId(),
                request.targetAccountId(),
                request.amount(),
                currency,
                token
        );

        log.info("[GATEWAY] Queued txId={} traceId={} source={} target={} amount={} {} maskedPan={}",
                txId, traceId, request.sourceAccountId(), request.targetAccountId(), request.amount(), currency, masked);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "status", "ACCEPTED",
                "txId", txId.toString(),
                "traceId", traceId,
                "maskedPan", masked,
                "networkToken", token
        ));
    }
}