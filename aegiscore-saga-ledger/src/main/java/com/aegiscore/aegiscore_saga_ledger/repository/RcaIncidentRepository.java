package com.aegiscore.aegiscore_saga_ledger.repository;

import com.aegiscore.aegiscore_saga_ledger.domain.RcaIncidentEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.UUID;

public interface RcaIncidentRepository extends JpaRepository<RcaIncidentEntity, UUID> {}