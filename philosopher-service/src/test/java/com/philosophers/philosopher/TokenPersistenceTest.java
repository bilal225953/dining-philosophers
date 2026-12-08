package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.LamportClock;
import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenNodeState;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Persistance des jetons (TokenStore) : un philosophe arrêté brutalement puis relancé recharge
 * son état au lieu de recréer son jeton initial.
 *
 * Tout est déterministe : les messages attendent dans des files FIFO, une par paire
 * expéditeur -> destinataire (comme les files d'envoi de HttpOutbox), et le test choisit quand
 * les livrer. Un arrêt brutal perd la file d'envoi de l'arrêté (elle est en mémoire) ; les messages
 * qui lui sont destinés attendent chez leurs expéditeurs (retry) jusqu'à son redémarrage.
 * Après chaque étape, on vérifie qu'aucune fourchette n'a deux jetons et que deux philosophes
 * qui partagent une fourchette ne mangent pas en même temps.
 */
@Timeout(60)
class TokenPersistenceTest {

    private static final int N = 5;

    /** Une table de N TokenNode, des files FIFO entre eux, et la base de chacun. */
    private static class Table {
        final TokenNode[] nodes = new TokenNode[N];
        final TokenStore[] stores = new TokenStore[N];
        final boolean[] down = new boolean[N];
        final CountDownLatch[] canEat = new CountDownLatch[N];   // demande en cours, null si le philosophe réfléchit
        final List<Deque<ProtocolMessage>> channels = new ArrayList<>();   // indice from * N + to
        final boolean persistent;
        int maxHolders;   // le plus grand nombre de détenteurs vu pour une même fourchette
        int violations;   // fois où deux philosophes ont mangé en même temps avec une même fourchette

        Table(boolean persistent) {
            this.persistent = persistent;
            for (int i = 0; i < N * N; i++) {
                channels.add(new ArrayDeque<>());
            }
            for (int id = 0; id < N; id++) {
                stores[id] = new MemoryTokenStore();
                nodes[id] = node(id);
            }
        }

        private TokenNode node(int id) {
            return new TokenNode(id, N, new LamportClock(), (to, m) -> channels.get(id * N + to).add(m), stores[id]);
        }

        void hungry(int id) {
            canEat[id] = nodes[id].requestForks(new int[] {id, (id + 1) % N});
            nodes[id].processPending();
        }

        boolean eating(int id) {
            return !down[id] && canEat[id] != null && canEat[id].getCount() == 0;
        }

        void finish(int id) {
            nodes[id].releaseForks();
            nodes[id].processPending();
            canEat[id] = null;
        }

        /** Livre le premier message de la file from -> to (le destinataire doit être en marche). */
        void deliver(int channel) {
            int to = channel % N;
            TokenNode node = nodes[to];
            node.deliver(channels.get(channel).poll());
            node.processPending();
        }

        /** Arrêt brutal : l'état en mémoire et la file d'envoi sont perdus, la base reste. */
        void crash(int id) {
            down[id] = true;
            canEat[id] = null;
            for (int to = 0; to < N; to++) {
                channels.get(id * N + to).clear();
            }
        }

        /** Nouveau processus : recharge la base (ou repart de zéro sans persistance). */
        void restart(int id) {
            if (!persistent) {
                stores[id] = new MemoryTokenStore();
            }
            nodes[id] = node(id);
            down[id] = false;
        }

        List<Integer> deliverableChannels() {
            List<Integer> ready = new ArrayList<>();
            for (int c = 0; c < N * N; c++) {
                if (!channels.get(c).isEmpty() && !down[c % N]) {
                    ready.add(c);
                }
            }
            return ready;
        }

        /** Détenteurs de chaque fourchette. Un philosophe arrêté détient ce que sa base dit qu'il détient. */
        int[] holders() {
            int[] holders = new int[N];
            for (int id = 0; id < N; id++) {
                if (down[id]) {
                    for (TokenStore.Token t : stores[id].tokens()) {
                        if (t.status() == TokenStore.Status.HELD) {
                            holders[t.fork()]++;
                        }
                    }
                } else {
                    nodes[id].snapshot().tokens().keySet().forEach(fork -> holders[fork]++);
                }
            }
            return holders;
        }

        /** Les deux propriétés, relevées après chaque étape. */
        void checkInvariants() {
            for (int h : holders()) {
                maxHolders = Math.max(maxHolders, h);
            }
            int[] eaters = new int[N];
            for (int id = 0; id < N; id++) {
                TokenNodeState s = nodes[id].snapshot();
                if (!down[id] && "EATING".equals(s.state())) {
                    for (int fork : s.currentRequest().forks()) {
                        if (++eaters[fork] > 1) {
                            violations++;
                        }
                    }
                }
            }
        }

        /**
         * Plus de panne : tout le monde redémarre, puis on livre et on finit les repas jusqu'au calme.
         * Renvoie false si la table ne se calme pas (par exemple un jeton qui fait des allers-retours).
         */
        boolean drain() {
            // les messages vers un philosophe arrêté attendaient : tout le monde redémarre
            for (int id = 0; id < N; id++) {
                if (down[id]) {
                    restart(id);
                }
            }
            for (int step = 0; step < 100_000; step++) {
                List<Integer> ready = deliverableChannels();
                if (!ready.isEmpty()) {
                    deliver(ready.get(step % ready.size()));   // chaque file à son tour
                } else {
                    boolean finished = false;
                    for (int id = 0; id < N; id++) {
                        if (eating(id)) {
                            finish(id);
                            finished = true;
                        }
                    }
                    if (!finished) {
                        return true;
                    }
                }
                checkInvariants();
            }
            return false;
        }

        boolean someoneStillHungry() {
            for (int id = 0; id < N; id++) {
                if (canEat[id] != null && canEat[id].getCount() > 0) {
                    return true;
                }
            }
            return false;
        }
    }

    // ===================== scénario de la consigne : P2 a donné son jeton =====================

    /** P2 donne F2 à P1, puis s'arrête brutalement avant que le jeton parte, puis redémarre. */
    private static Table p2GivesItsTokenThenCrashes(boolean persistent) {
        Table table = new Table(persistent);
        table.hungry(1);                          // P1 veut F1 et F2 ; P2 réfléchit
        table.deliver(1 * N + 2);                 // P2 reçoit la demande et donne F2 à P1
        assertFalse(table.nodes[2].snapshot().tokens().containsKey(2), "P2 a donné son jeton");
        table.crash(2);                           // le jeton était encore dans la file d'envoi de P2
        table.restart(2);
        table.checkInvariants();
        return table;
    }

    @Test
    void restartedPhilosopherReloadsItsStateInsteadOfRecreatingItsToken() {
        Table table = p2GivesItsTokenThenCrashes(true);

        // P2 sait qu'il a donné F2 (seq 1) : il ne la recrée pas, et renvoie le jeton perdu avec sa file
        assertEquals(List.of(), List.copyOf(table.nodes[2].snapshot().tokens().keySet()));
        assertEquals(1, table.maxHolders, "jamais deux jetons pour une fourchette");
        assertTrue(table.drain());
        assertTrue(table.canEat[1] == null, "P1 a mangé avec le jeton renvoyé");
        assertEquals(1, table.maxHolders);
        assertEquals(0, table.violations);
        int[] holders = table.holders();
        for (int fork = 0; fork < N; fork++) {
            assertEquals(1, holders[fork], "F" + fork + " : exactement un jeton, ni perdu ni dupliqué");
        }
    }

    /** Contre-épreuve : sans persistance, P2 relancé recrée F2 alors que le vrai jeton existe encore. */
    @Test
    void withoutPersistenceTheRestartedPhilosopherCreatesASecondToken() {
        Table table = p2GivesItsTokenThenCrashes(false);

        assertTrue(table.nodes[2].snapshot().tokens().containsKey(2), "P2 croit de nouveau détenir F2");
        // le vrai jeton F2 a été perdu avec la file d'envoi : ici, un seul jeton "fantôme", chez P2.
        // Si le transfert était arrivé avant l'arrêt, il y en aurait deux : voir le test suivant.
        Table second = new Table(false);
        second.hungry(1);
        second.deliver(1 * N + 2);   // P2 donne F2
        second.deliver(2 * N + 1);   // P1 reçoit F2 : le transfert est arrivé
        second.crash(2);
        second.restart(2);
        second.checkInvariants();
        assertEquals(2, second.maxHolders, "deux jetons pour F2 : chez P1 et chez P2 relancé");
    }

    // ===================== pannes au hasard =====================

    /** Résultat de 300 exécutions au hasard. */
    private record Runs(int withDuplicateToken, int violations, int neverCalm) {
    }

    /**
     * 300 exécutions de 400 étapes : messages livrés au hasard (FIFO par paire), philosophes affamés
     * et repas finis au hasard, arrêts brutaux et redémarrages de n'importe quel philosophe, à
     * n'importe quel moment (y compris en plein repas ou avec un jeton en transit). Puis plus de
     * panne : avec la persistance, tout le monde doit avoir mangé et chaque fourchette a un seul jeton.
     */
    private static Runs randomRuns(boolean persistent) {
        int withDuplicate = 0;
        int violations = 0;
        int neverCalm = 0;
        for (int seed = 0; seed < 300; seed++) {
            Random random = new Random(seed);
            Table table = new Table(persistent);
            for (int step = 0; step < 400; step++) {
                int action = random.nextInt(100);
                int id = random.nextInt(N);
                List<Integer> ready = table.deliverableChannels();
                if (action < 8 && !table.down[id] && table.canEat[id] == null) {
                    table.hungry(id);
                } else if (action < 16 && table.eating(id)) {
                    table.finish(id);
                } else if (action < 19 && !table.down[id]) {
                    table.crash(id);
                } else if (action < 25 && table.down[id]) {
                    table.restart(id);
                } else if (!ready.isEmpty()) {
                    table.deliver(ready.get(random.nextInt(ready.size())));
                }
                table.checkInvariants();
            }
            boolean calm = table.drain();
            withDuplicate += table.maxHolders > 1 ? 1 : 0;
            violations += table.violations;
            neverCalm += calm ? 0 : 1;
            if (persistent) {
                assertTrue(calm, "graine " + seed + " : la table se calme");
                assertFalse(table.someoneStillHungry(), "graine " + seed + " : un philosophe attend toujours");
                for (int h : table.holders()) {
                    assertEquals(1, h, "graine " + seed + " : un jeton par fourchette à la fin");
                }
            }
        }
        return new Runs(withDuplicate, violations, neverCalm);
    }

    @Test
    void randomCrashesAndRestartsNeverDuplicateNorLoseAToken() {
        Runs runs = randomRuns(true);
        assertEquals(0, runs.withDuplicateToken(), "aucune exécution avec deux jetons pour une fourchette");
        assertEquals(0, runs.violations(), "aucune violation");
    }

    @Test
    void withoutPersistenceRandomCrashesDuplicateTokens() {
        Runs runs = randomRuns(false);
        System.out.printf("[persistance] sans base : %d exécutions sur 300 avec un jeton dupliqué, %d violations, "
                + "%d tables qui ne se calment jamais%n", runs.withDuplicateToken(), runs.violations(), runs.neverCalm());
        assertTrue(runs.withDuplicateToken() > 0, "sans persistance, un redémarrage finit par dupliquer un jeton");
    }

    /** La base sait aussi les demandes : après un redémarrage, P2 connaît encore celle de P3. */
    @Test
    void pendingRequestsSurviveARestart() {
        Table table = new Table(true);
        table.hungry(2);
        table.hungry(3);   // P3 veut F3 et F4 ; P2 reçoit sa demande
        table.deliver(3 * N + 2);
        List<String> before = table.nodes[2].snapshot().queue().stream().map(RequestMessage::requestId).toList();
        assertEquals(2, before.size());

        table.crash(2);
        table.restart(2);

        // sa propre demande est annulée (release diffusé), celle de P3 est rechargée
        List<RequestMessage> after = table.nodes[2].snapshot().queue();
        assertEquals(1, after.size());
        assertEquals(3, after.get(0).from());
        assertTrue(table.drain());
        assertTrue(table.canEat[3] == null, "P3 a fini par manger");
    }
}
