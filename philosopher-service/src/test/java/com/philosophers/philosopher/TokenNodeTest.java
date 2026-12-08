package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.philosophers.common.LamportClock;
import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Règles du protocole à jetons, testées sur un seul nœud : P1 parmi 5 philosophes.
 * L'envoi est simulé (Mockito) et les messages sont traités dans le thread du test
 * (processPending), donc tout est déterministe.
 */
@Timeout(10)
class TokenNodeTest {

    private TokenNode.Outbox outbox;
    private LamportClock clock;
    private TokenNode p1;

    @BeforeEach
    void setUp() {
        outbox = mock(TokenNode.Outbox.class);
        clock = new LamportClock();
        p1 = new TokenNode(1, 5, clock, outbox);
    }

    private static RequestMessage request(int from, long ts, int... forks) {
        return new RequestMessage("r-" + from + "-" + ts, from, ts, java.util.Arrays.stream(forks).boxed().toList());
    }

    private void receive(ProtocolMessage message) {
        p1.deliver(message);
        p1.processPending();
    }

    private CountDownLatch hungry(int... forks) {
        CountDownLatch canEat = p1.requestForks(forks);
        p1.processPending();
        return canEat;
    }

    /** Vérifie que P1 a envoyé le jeton de cette fourchette à ce philosophe. */
    private void verifyTokenSent(int fork, int to) {
        verify(outbox).send(eq(to), argThat(m -> m instanceof TokenMessage t && t.forkId() == fork && t.to() == to));
    }

    private void verifyNoTokenSent() {
        verify(outbox, never()).send(anyInt(), argThat(m -> m instanceof TokenMessage));
    }

    private Map<Integer, Long> tokens() {
        return p1.snapshot().tokens();
    }

    // ===================== état initial et diffusion =====================

    @Test
    void initiallyPiHoldsTheTokenOfFi() {
        assertEquals(Map.of(1, 0L), tokens());
        assertEquals("THINKING", p1.snapshot().state());
    }

    @Test
    void hungryBroadcastsATimestampedRequestToAllOthers() {
        hungry(1, 2);

        RequestMessage mine = p1.snapshot().currentRequest();
        assertEquals(1, mine.ts());   // horloge 0, puis tick
        for (int other : new int[] {0, 2, 3, 4}) {
            verify(outbox).send(other, mine);
        }
        verify(outbox, never()).send(eq(1), any());
        verify(outbox, times(4)).send(anyInt(), any());
    }

    // ===================== règle d'attribution =====================

    @Test
    void idleHolderGivesTheTokenToTheOnlyRequester() {
        receive(request(0, 3, 0, 1));   // P0 veut F0 et F1, P1 réfléchit

        verifyTokenSent(1, 0);
        assertTrue(tokens().isEmpty());
    }

    @Test
    void tokenNobodyWantsStaysWithItsHolder() {
        receive(request(3, 3, 3, 4));   // P3 ne veut pas F1

        verifyNoTokenSent();
        assertEquals(Map.of(1, 0L), tokens());
    }

    /** P1 mange avec F1 et F2 : les demandes s'accumulent dans sa file sans que rien ne bouge. */
    private void p1Eats() {
        hungry(1, 2);
        receive(new TokenMessage(2, 1, 2, 1, 1));
        clearInvocations(outbox);
    }

    private void p1FinishesEating() {
        p1.releaseForks();
        p1.processPending();
    }

    @Test
    void atTheEndOfAMealEachTokenGoesToTheOldestRequest() {
        p1Eats();
        receive(request(2, 7, 2, 3));   // P2 veut F2 (ts 7)
        receive(request(0, 4, 0, 1));   // P0 veut F1 (ts 4)
        receive(request(3, 9, 1, 3));   // P3 veut aussi F1, mais ts 9 > 4

        p1FinishesEating();

        verifyTokenSent(1, 0);          // F1 va au plus ancien qui la veut : P0
        verifyTokenSent(2, 2);          // F2 n'est voulue que par P2
        verify(outbox, never()).send(eq(3), argThat(m -> m instanceof TokenMessage));
    }

    @Test
    void sameTsIsDecidedByThePhilosopherId() {
        p1Eats();
        receive(request(3, 4, 1, 3));   // P3 et P0 ont le même ts : P0 passe avant
        receive(request(0, 4, 0, 1));

        p1FinishesEating();

        verifyTokenSent(1, 0);
        verify(outbox, never()).send(eq(3), argThat(m -> m instanceof TokenMessage));
    }

    @Test
    void hungryPhilosopherCedesToAnOlderRequest() {
        clock.receive(9);
        hungry(1, 2);                              // ma demande : ts = 11
        receive(request(0, 5, 0, 1));              // P0 (ts 5) est plus ancien et veut F1

        verifyTokenSent(1, 0);
        assertEquals("HUNGRY", p1.snapshot().state());
    }

    @Test
    void hungryPhilosopherKeepsItsTokenAgainstAYoungerRequest() {
        hungry(1, 2);                              // ma demande : ts = 1
        receive(request(0, 5, 0, 1));              // P0 (ts 5) est plus récent

        verifyNoTokenSent();
        assertEquals(Map.of(1, 0L), tokens());
    }

    @Test
    void philosopherEatsAsSoonAsItHoldsAllItsTokens() {
        CountDownLatch canEat = hungry(1, 2);
        assertEquals(1, canEat.getCount());        // F2 manque

        receive(new TokenMessage(2, 1, 2, 1, 5));  // P2 lui envoie F2

        assertEquals(0, canEat.getCount());
        assertEquals("EATING", p1.snapshot().state());
    }

    @Test
    void eatingPhilosopherNeverCedesEvenToAnOlderRequest() {
        clock.receive(99);
        p1Eats();                                  // ma demande : ts = 101
        receive(request(0, 1, 0, 1));              // P0, ts 1, bien plus ancien, veut F1

        verifyNoTokenSent();                       // pendant le repas : rien ne bouge
        p1FinishesEating();
        verifyTokenSent(1, 0);                     // à la fin du repas, F1 part chez P0
    }

    @Test
    void endOfMealBroadcastsReleaseAndForgetsTheRequest() {
        p1Eats();
        String requestId = p1.snapshot().currentRequest().requestId();

        p1FinishesEating();

        for (int other : new int[] {0, 2, 3, 4}) {
            verify(outbox).send(eq(other), argThat(m -> m instanceof ReleaseMessage r
                    && r.requestId().equals(requestId) && r.from() == 1));
        }
        assertEquals("THINKING", p1.snapshot().state());
        assertNull(p1.snapshot().currentRequest());
        assertTrue(p1.snapshot().queue().isEmpty());
        assertEquals(Map.of(1, 0L, 2, 1L), tokens());   // personne n'attend : il garde ses jetons
    }

    // ===================== anti-famine : le ts d'origine est conservé =====================

    @Test
    void requestKeepsItsOriginalTsAndWinsAgainstNewerRequests() {
        hungry(1, 2);                                    // ma demande : ts = 1
        long myTs = p1.snapshot().currentRequest().ts();
        receive(request(0, 1, 0, 1));                    // P0 (1, 0) passe avant (1, 1) : je cède F1
        verifyTokenSent(1, 0);

        // beaucoup de messages plus récents font avancer mon horloge
        receive(request(2, 50, 2, 3));
        receive(new TokenMessage(2, 1, 2, 1, 60));       // je reçois F2
        assertTrue(clock.get() > 60);

        // mon ticket n'a pas changé
        assertEquals(myTs, p1.snapshot().currentRequest().ts());
        // P2 (ts 50) veut F2, mais ma demande (ts 1) est plus ancienne : je garde F2
        verify(outbox, never()).send(eq(2), argThat(m -> m instanceof TokenMessage));

        // P0 a fini : F1 revient, je mange
        receive(new ReleaseMessage("r-0-1", 0, 1, 70));
        receive(new TokenMessage(1, 2, 0, 1, 71));
        assertEquals("EATING", p1.snapshot().state());
    }

    // ===================== idempotence =====================

    @Test
    void duplicateRequestIdIsIgnored() {
        RequestMessage fromP3 = request(3, 4, 3, 4);
        receive(fromP3);
        receive(fromP3);   // renvoyée par un retry

        assertEquals(List.of(fromP3), p1.snapshot().queue());
    }

    @Test
    void requestArrivingAfterItsReleaseIsIgnored() {
        RequestMessage fromP0 = request(0, 4, 0, 1);
        receive(new ReleaseMessage(fromP0.requestId(), 0, fromP0.ts(), 6));   // le release a doublé la demande
        receive(fromP0);

        assertTrue(p1.snapshot().queue().isEmpty());
        verifyNoTokenSent();   // sinon P1 enverrait F1 à une demande déjà servie
    }

    @Test
    void tokenWithSeqAlreadySeenIsIgnored() {
        TokenMessage f2 = new TokenMessage(2, 3, 2, 1, 1);
        receive(f2);
        assertEquals(3L, tokens().get(2));

        // P1 cède F2 à P2 (seq 4), puis reçoit une copie en retard de l'ancien envoi (seq 3)
        receive(request(2, 9, 2, 3));
        verifyTokenSent(2, 2);
        receive(f2);

        assertEquals(Map.of(1, 0L), tokens());   // pas de deuxième jeton F2
    }

    @Test
    void sentTokensCarryAnIncreasingSeq() {
        receive(request(0, 3, 0, 1));
        verify(outbox).send(eq(0), argThat(m -> m instanceof TokenMessage t && t.forkId() == 1 && t.seq() == 1));
    }

    // ===================== horloge de Lamport =====================

    @Test
    void lamportClockIsMergedOnEveryReceivedMessage() {
        receive(request(3, 100, 3, 4));
        assertTrue(clock.get() > 100, "demande");

        receive(new TokenMessage(4, 1, 4, 1, 200));
        assertTrue(clock.get() > 200, "jeton");

        receive(new ReleaseMessage("r-3-100", 3, 100, 300));
        assertTrue(clock.get() > 300, "release");
    }

    @Test
    void sentTokenCarriesAClockGreaterThanEverythingSeenBefore() {
        receive(new ReleaseMessage("x", 4, 0, 500));   // horloge > 500
        receive(request(0, 3, 0, 1));

        verify(outbox).send(eq(0), argThat(m -> m instanceof TokenMessage t && t.lamport() > 500));
    }
}
