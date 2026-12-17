package com.aegiscore.aegiscore_saga_ledger.controller;

import com.aegiscore.aegiscore_saga_ledger.domain.RcaIncidentEntity;
import com.aegiscore.aegiscore_saga_ledger.repository.AccountRepository;
import com.aegiscore.aegiscore_saga_ledger.repository.LedgerEntryRepository;
import com.aegiscore.aegiscore_saga_ledger.repository.RcaIncidentRepository;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/ledger")
@CrossOrigin(origins = "*")
public class LedgerQueryController {

    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final RcaIncidentRepository rcaIncidentRepository;

    public LedgerQueryController(AccountRepository accountRepository,
                                 LedgerEntryRepository ledgerEntryRepository,
                                 RcaIncidentRepository rcaIncidentRepository) {
        this.accountRepository = accountRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
        this.rcaIncidentRepository = rcaIncidentRepository;
    }

    @GetMapping("/accounts/{accountId}")
    @SuppressWarnings("rawtypes")
    public ResponseEntity getAccountStatement(@PathVariable String accountId) {
        return accountRepository.findById(accountId)
                .map(account -> ResponseEntity.ok(Map.of(
                        "account", account,
                        "entries", ledgerEntryRepository.findByAccountIdOrderByCreatedAtDesc(accountId)
                )))
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/incidents")
    public List<RcaIncidentEntity> getRcaIncidents() {
        return rcaIncidentRepository.findAll();
    }
}