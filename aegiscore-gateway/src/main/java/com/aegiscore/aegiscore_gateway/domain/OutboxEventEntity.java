package com.aegiscore.aegiscore_gateway.domain;

import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEventEntity {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "partition_key", nullable = false)
    private String partitionKey;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", columnDefinition = "jsonb", nullable = false)
    private String payload;

    @Column(name = "published", nullable = false)
    private boolean published;

    public OutboxEventEntity() {}

    public OutboxEventEntity(UUID eventId, String partitionKey, String payload, boolean published) {
        this.eventId = eventId;
        this.partitionKey = partitionKey;
        this.payload = payload;
        this.published = published;
    }

    public UUID getEventId() { return eventId; }
    public String getPartitionKey() { return partitionKey; }
    public String getPayload() { return payload; }
    public boolean isPublished() { return published; }
    public void setPublished(boolean published) { this.published = published; }
}