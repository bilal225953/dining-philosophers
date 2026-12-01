package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Mode TOKEN de bout en bout avec le transport KAFKA : 5 applications philosophe complètes qui
 * s'échangent demandes, jetons et libérations par les topics philosopher-{id}-inbox, sur un
 * Kafka embarqué (pas de Docker). Les événements sont lus sur philosopher-events.
 */
@EmbeddedKafka(partitions = 1, topics = {"philosopher-events",
        "philosopher-0-inbox", "philosopher-1-inbox", "philosopher-2-inbox", "philosopher-3-inbox", "philosopher-4-inbox"})
@Timeout(120)
class TokenKafkaTest {

    @Test
    void fivePhilosophersOverKafkaEat200MealsWithoutViolation(EmbeddedKafkaBroker broker) throws Exception {
        try (KafkaTable table = new KafkaTable(broker.getBrokersAsString())) {
            for (int id = 0; id < 5; id++) {
                table.startPhilosopher(id, 5, 40, "TOKEN", "0-2", "0-2");
            }
            table.startMonitorReader();

            table.startLoops();

            assertTrue(table.waitAllFinished(5, 90_000), "les 5 philosophes finissent : pas d'interblocage");
            assertEquals(200, table.totalMeals());
            assertEquals(0, table.violationsInArrivalOrder(), "ordre d'arrivée dans le topic");
            assertEquals(0, table.events.violationsInLamportOrder(), "ordre de Lamport");
        }
    }
}
