package com.aegiscore.aegiscore_gateway.repository;

import com.aegiscore.aegiscore_gateway.domain.EventStoreEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface EventStoreRepository extends JpaRepository<EventStoreEntity, UUID> {}