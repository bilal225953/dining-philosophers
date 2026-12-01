package com.philosophers.common;

/**
 * Horloge logique de Lamport.
 *
 * Règles :
 *  - événement local : horloge = horloge + 1
 *  - réception d'un message portant la valeur m : horloge = max(horloge, m) + 1
 *
 * Les méthodes sont synchronized car plusieurs threads (boucle du philosophe,
 * contrôleurs HTTP) peuvent utiliser la même horloge.
 */
public class LamportClock {

    private long time;

    public LamportClock() {
        this(0);
    }

    public LamportClock(long initialTime) {
        this.time = initialTime;
    }

    /** Événement local (ou envoi d'un message) : renvoie la nouvelle valeur. */
    public synchronized long tick() {
        time++;
        return time;
    }

    /** Réception d'un message portant la valeur {@code received} : renvoie la nouvelle valeur. */
    public synchronized long receive(long received) {
        time = Math.max(time, received) + 1;
        return time;
    }

    /** Valeur courante, sans modifier l'horloge. */
    public synchronized long get() {
        return time;
    }
}
