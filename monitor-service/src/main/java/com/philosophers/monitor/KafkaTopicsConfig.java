package com.philosophers.monitor;

import com.philosophers.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Crée le topic des événements au démarrage s'il n'existe pas (transport KAFKA). */
@Configuration
@ConditionalOnProperty(name = "monitor.transport", havingValue = "KAFKA")
public class KafkaTopicsConfig {

    /**
     * Une seule partition : Kafka ne garantit l'ordre qu'à l'intérieur d'une partition, et le
     * vérificateur doit voir "DONE de P1" avant "EATING de P2" (événements de clés différentes).
     */
    @Bean
    public NewTopic eventsTopic() {
        return TopicBuilder.name(Topics.EVENTS).partitions(1).replicas(1).build();
    }
}
