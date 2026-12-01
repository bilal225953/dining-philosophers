package com.philosophers.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class LamportClockTest {

    @Test
    void startsAtZero() {
        assertEquals(0, new LamportClock().get());
    }

    @Test
    void tickAddsOneForEachLocalEvent() {
        LamportClock clock = new LamportClock();
        assertEquals(1, clock.tick());
        assertEquals(2, clock.tick());
        assertEquals(3, clock.tick());
    }

    @Test
    void receiveTakesMaxPlusOneWhenMessageIsAhead() {
        LamportClock clock = new LamportClock(3);
        assertEquals(11, clock.receive(10));
    }

    @Test
    void receiveTakesMaxPlusOneWhenLocalIsAhead() {
        LamportClock clock = new LamportClock(10);
        assertEquals(11, clock.receive(3));
    }

    @Test
    void receiveEqualValueStillAdvances() {
        LamportClock clock = new LamportClock(5);
        assertEquals(6, clock.receive(5));
    }

    @Test
    void clockNeverGoesBackwards() {
        LamportClock clock = new LamportClock();
        long previous = clock.get();
        for (long received : new long[] {4, 0, 9, 2, 9}) {
            long now = clock.receive(received);
            assertTrue(now > previous);
            previous = now;
        }
    }

    @Test
    void concurrentTicksAreNotLost() throws InterruptedException {
        LamportClock clock = new LamportClock();
        int threads = 8;
        int ticksPerThread = 1000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                for (int i = 0; i < ticksPerThread; i++) {
                    clock.tick();
                }
                done.countDown();
            });
        }
        assertTrue(done.await(10, TimeUnit.SECONDS));
        pool.shutdown();
        assertEquals(threads * ticksPerThread, clock.get());
    }
}
