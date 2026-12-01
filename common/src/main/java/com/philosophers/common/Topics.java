package com.philosophers.common;

/**
 * Noms des topics Kafka (transport KAFKA).
 *
 * <pre>
 *  philosopher-events        philosophes -> moniteur            clé = philosopherId
 *  fork-requests             philosophes -> superviseur         clé = philosopherId
 *  fork-replies              superviseur -> philosophes         clé = philosopherId
 *  philosopher-{id}-inbox    messages du protocole TOKEN pour Pid
 * </pre>
 */
public final class Topics {

    public static final String EVENTS = "philosopher-events";
    public static final String FORK_REQUESTS = "fork-requests";
    public static final String FORK_REPLIES = "fork-replies";

    /** Nombre de partitions de fork-requests : le superviseur traite les requêtes en parallèle. */
    public static final int FORK_REQUESTS_PARTITIONS = 5;

    private Topics() {
    }

    /** Boîte aux lettres du philosophe id (mode TOKEN). */
    public static String inbox(int philosopherId) {
        return "philosopher-" + philosopherId + "-inbox";
    }
}
