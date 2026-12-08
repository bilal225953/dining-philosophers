package com.philosophers.philosopher;

import com.philosophers.philosopher.TokenStore.Status;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Mode TOKEN : le jeton d'une fourchette tel que ce philosophe le connaît (une ligne par fourchette). */
@Entity
@Table(name = "fork_tokens")
public class TokenEntity {

    // Integer et pas int : un identifiant non nul fait faire à save() une mise à jour si la ligne existe
    @Id
    private Integer forkId;

    private long seq;

    @Enumerated(EnumType.STRING)
    private Status status;

    // "to" est un mot réservé en SQL, d'où ce nom
    private int sentTo;

    protected TokenEntity() {
        // requis par JPA
    }

    public TokenEntity(TokenStore.Token token) {
        this.forkId = token.fork();
        this.seq = token.seq();
        this.status = token.status();
        this.sentTo = token.to();
    }

    public TokenStore.Token toToken() {
        return new TokenStore.Token(forkId, seq, status, sentTo);
    }
}
