package com.aegiscore.aegiscore_saga_ledger.repository;

import com.aegiscore.aegiscore_saga_ledger.domain.LedgerEventStoreEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.UUID;

public interface LedgerEventStoreRepository extends JpaRepository<LedgerEventStoreEntity, UUID> {}