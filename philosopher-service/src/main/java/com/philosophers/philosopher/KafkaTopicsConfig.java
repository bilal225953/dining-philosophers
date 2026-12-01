package com.philosophers.philosopher;

import com.philosophers.common.Topics;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Transport KAFKA : crée au démarrage les topics dont ce philosophe a besoin, s'ils n'existent pas
 * (même définition que dans le moniteur et le superviseur : le premier arrivé les crée).
 */
@Configuration
@ConditionalOnProperty(name = "philosopher.transport", havingValue = "KAFKA")
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics philosopherTopics(PhilosopherProperties props) {
        List<NewTopic> topics = new ArrayList<>();
        topics.add(TopicBuilder.name(Topics.EVENTS).partitions(1).replicas(1).build());
        if (props.mode() == Mode.TOKEN) {
            // les demandes sont diffusées à tous : on prépare les N boîtes aux lettres
            for (int id = 0; id < props.count(); id++) {
                topics.add(TopicBuilder.name(Topics.inbox(id)).partitions(1).replicas(1).build());
            }
        } else if (props.mode() != Mode.SPOILED) {
            topics.add(TopicBuilder.name(Topics.FORK_REQUESTS)
                    .partitions(Topics.FORK_REQUESTS_PARTITIONS).replicas(1).build());
            topics.add(TopicBuilder.name(Topics.FORK_REPLIES).partitions(1).replicas(1).build());
        }
        return new KafkaAdmin.NewTopics(topics.toArray(NewTopic[]::new));
    }
}
