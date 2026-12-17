package com.aegiscore.aegiscore_saga_ledger.repository;

import com.aegiscore.aegiscore_saga_ledger.domain.LedgerEntryEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntryEntity, UUID> {
    List<LedgerEntryEntity> findByAccountIdOrderByCreatedAtDesc(String accountId);
}