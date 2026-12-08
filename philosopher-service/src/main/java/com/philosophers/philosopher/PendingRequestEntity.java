package com.philosophers.philosopher;

import com.philosophers.common.RequestMessage;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.util.Arrays;

/** Mode TOKEN : une demande en attente connue de ce philosophe (la sienne ou celle d'un autre). */
@Entity
@Table(name = "pending_requests")
public class PendingRequestEntity {

    @Id
    private String requestId;

    // "from" est un mot réservé en SQL, d'où ce nom
    private int philosopherId;

    private long ts;

    // fourchettes sous forme de texte, par exemple "2,3"
    private String forks;

    protected PendingRequestEntity() {
        // requis par JPA
    }

    public PendingRequestEntity(RequestMessage request) {
        this.requestId = request.requestId();
        this.philosopherId = request.from();
        this.ts = request.ts();
        this.forks = String.join(",", request.forks().stream().map(String::valueOf).toList());
    }

    public RequestMessage toRequest() {
        return new RequestMessage(requestId, philosopherId, ts,
                Arrays.stream(forks.split(",")).map(Integer::valueOf).toList());
    }
}
