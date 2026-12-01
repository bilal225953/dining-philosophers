package com.philosophers.monitor;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Un événement stocké dans H2. */
@Entity
@Table(name = "events")
public class EventEntity {

    @Id
    @GeneratedValue
    private Long id;

    private int philosopherId;

    @Enumerated(EnumType.STRING)
    private EventType type;

    private long lamport;

    // "timestamp" est un mot réservé en SQL, d'où ce nom de colonne
    @Column(name = "event_time")
    private long timestamp;

    // fourchettes sous forme de texte, par exemple "2,3"
    private String forks;

    private String requestId;

    protected EventEntity() {
        // requis par JPA
    }

    public EventEntity(PhilosopherEvent event) {
        this.philosopherId = event.philosopherId();
        this.type = event.type();
        this.lamport = event.lamport();
        this.timestamp = event.timestamp();
        this.forks = event.forks() == null ? ""
                : String.join(",", event.forks().stream().map(String::valueOf).toList());
        this.requestId = event.requestId();
    }

    public Long getId() {
        return id;
    }

    public int getPhilosopherId() {
        return philosopherId;
    }

    public EventType getType() {
        return type;
    }

    public long getLamport() {
        return lamport;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getForks() {
        return forks;
    }

    public String getRequestId() {
        return requestId;
    }
}
