package com.aegiscore.aegiscore_saga_ledger.service;

import com.aegiscore.aegiscore_saga_ledger.domain.AccountEntity;
import com.aegiscore.aegiscore_saga_ledger.domain.LedgerEntryEntity;
import com.aegiscore.aegiscore_saga_ledger.domain.LedgerEventStoreEntity;
import com.aegiscore.aegiscore_saga_ledger.domain.RcaIncidentEntity;
import com.aegiscore.aegiscore_saga_ledger.repository.AccountRepository;
import com.aegiscore.aegiscore_saga_ledger.repository.LedgerEntryRepository;
import com.aegiscore.aegiscore_saga_ledger.repository.LedgerEventStoreRepository;
import com.aegiscore.aegiscore_saga_ledger.repository.RcaIncidentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

@Service
public class SagaLedgerService {

    private static final Logger log = LoggerFactory.getLogger(SagaLedgerService.class);
    private static final String EVENTS_TOPIC = "aegiscore.tx.events";
    private static final String FEE_POOL_ACCOUNT = "FEE-POOL-01";

    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final LedgerEventStoreRepository eventStoreRepository;
    private final RcaIncidentRepository rcaIncidentRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public SagaLedgerService(AccountRepository accountRepository,
                             LedgerEntryRepository ledgerEntryRepository,
                             LedgerEventStoreRepository eventStoreRepository,
                             RcaIncidentRepository rcaIncidentRepository,
                             KafkaTemplate<String, String> kafkaTemplate,
                             ObjectMapper objectMapper) {
        this.accountRepository = accountRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
        this.eventStoreRepository = eventStoreRepository;
        this.rcaIncidentRepository = rcaIncidentRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void processRiskEvaluatedEvent(UUID txId,
                                          String traceId,
                                          String sourceId,
                                          String targetId,
                                          BigDecimal amount,
                                          BigDecimal feeAmount,
                                          String currency,
                                          String riskStatus,
                                          String riskReason) {
        Instant now = Instant.now();

        if (!"RISK_APPROVED".equalsIgnoreCase(riskStatus)) {
            compensateAndLogRca(txId, traceId, sourceId, "RISK_GATE", riskReason, now);
            return;
        }

        List<String> lockOrder = new ArrayList<>(List.of(sourceId, targetId));
        if (feeAmount.compareTo(BigDecimal.ZERO) > 0) {
            lockOrder.add(FEE_POOL_ACCOUNT);
        }
        Collections.sort(lockOrder);

        Map<String, AccountEntity> lockedAccounts = new HashMap<>();
        for (String accId : lockOrder) {
            Optional<AccountEntity> found = accountRepository.findByIdForUpdate(accId);
            if (found.isEmpty()) {
                compensateAndLogRca(txId, traceId, sourceId, "LEDGER_ACCOUNT_LOOKUP",
                        "ACCOUNT_NOT_FOUND: " + accId, now);
                return;
            }
            lockedAccounts.put(accId, found.get());
        }

        AccountEntity source = lockedAccounts.get(sourceId);
        AccountEntity target = lockedAccounts.get(targetId);
        BigDecimal totalDebit = amount.add(feeAmount);

        if (!"ACTIVE".equalsIgnoreCase(source.getStatus()) || !"ACTIVE".equalsIgnoreCase(target.getStatus())) {
            compensateAndLogRca(txId, traceId, sourceId, "LEDGER_STATUS_CHECK", "INACTIVE_OR_FROZEN_ACCOUNT", now);
            return;
        }
        if (source.getBalance().compareTo(totalDebit) < 0) {
            compensateAndLogRca(txId, traceId, sourceId, "LEDGER_NSF_CHECK",
                    "INSUFFICIENT_FUNDS: required=" + totalDebit + " available=" + source.getBalance(), now);
            return;
        }

        source.setBalance(source.getBalance().subtract(totalDebit));
        source.setUpdatedAt(now);
        target.setBalance(target.getBalance().add(amount));
        target.setUpdatedAt(now);
        accountRepository.save(source);
        accountRepository.save(target);

        ledgerEntryRepository.save(new LedgerEntryEntity(
                UUID.randomUUID(), txId, traceId, sourceId, "DEBIT", totalDebit, currency, now));
        ledgerEntryRepository.save(new LedgerEntryEntity(
                UUID.randomUUID(), txId, traceId, targetId, "CREDIT", amount, currency, now));

        if (feeAmount.compareTo(BigDecimal.ZERO) > 0) {
            AccountEntity feePool = lockedAccounts.get(FEE_POOL_ACCOUNT);
            feePool.setBalance(feePool.getBalance().add(feeAmount));
            feePool.setUpdatedAt(now);
            accountRepository.save(feePool);

            ledgerEntryRepository.save(new LedgerEntryEntity(
                    UUID.randomUUID(), txId, traceId, FEE_POOL_ACCOUNT, "CREDIT", feeAmount, currency, now));
        }

        String settledPayload = toJson(Map.of(
                "txId", txId.toString(),
                "traceId", traceId,
                "status", "SETTLED",
                "sourceAccountId", sourceId,
                "targetAccountId", targetId,
                "amount", amount,
                "feeAmount", feeAmount
        ));

        eventStoreRepository.save(new LedgerEventStoreEntity(
                UUID.randomUUID(), sourceId, "TRANSACTION_SETTLED", settledPayload, now));
        kafkaTemplate.send(EVENTS_TOPIC, sourceId, settledPayload);

        log.info("[SAGA-LEDGER] SETTLED txId={} traceId={} {} -> {} amount={} fee={}",
                txId, traceId, sourceId, targetId, amount, feeAmount);
    }

    private void compensateAndLogRca(UUID txId, String traceId, String sourceId,
                                     String stage, String reason, Instant now) {
        rcaIncidentRepository.save(new RcaIncidentEntity(
                UUID.randomUUID(), txId, traceId, stage, reason, now));

        String failedPayload = toJson(Map.of(
                "txId", txId.toString(),
                "traceId", traceId,
                "status", "COMPENSATED_FAILED",
                "stage", stage,
                "reason", reason
        ));

        eventStoreRepository.save(new LedgerEventStoreEntity(
                UUID.randomUUID(), sourceId, "TRANSACTION_COMPENSATED", failedPayload, now));
        kafkaTemplate.send(EVENTS_TOPIC, sourceId, failedPayload);

        log.warn("[SAGA-COMPENSATE] txId={} traceId={} stage={} reason={}", txId, traceId, stage, reason);
    }

    private String toJson(Map<String, Object> data) {
        try {
            return objectMapper.writeValueAsString(data);
        } catch (Exception e) {
            throw new IllegalStateException("JSON serialization error", e);
        }
    }
}