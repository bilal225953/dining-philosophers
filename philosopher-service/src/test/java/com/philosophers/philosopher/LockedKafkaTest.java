package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Version centralisée avec le transport KAFKA : le vrai superviseur (mode LOCKED) lit fork-requests
 * et répond sur fork-replies ; 5 philosophes, 200 repas, aucune violation.
 */
@EmbeddedKafka(partitions = 1, topics = {"philosopher-events", "fork-replies"})
@Timeout(120)
class LockedKafkaTest {

    @Test
    void fivePhilosophersAndSupervisorOverKafkaEat200MealsWithoutViolation(EmbeddedKafkaBroker broker) throws Exception {
        broker.addTopics(new org.apache.kafka.clients.admin.NewTopic("fork-requests", 5, (short) 1));
        try (KafkaTable table = new KafkaTable(broker.getBrokersAsString())) {
            table.startSupervisor("locked", 5);
            for (int id = 0; id < 5; id++) {
                table.startPhilosopher(id, 5, 40, "LOCKED", "0-2", "0-2");
            }
            table.startMonitorReader();

            table.startLoops();

            assertTrue(table.waitAllFinished(5, 90_000), "les 5 philosophes finissent");
            assertEquals(200, table.totalMeals());
            assertEquals(0, table.events.violationsInLamportOrder(), "ordre de Lamport");
            assertEquals(0, table.violationsInArrivalOrder(), "ordre d'arrivée dans le topic");
        }
    }
}
