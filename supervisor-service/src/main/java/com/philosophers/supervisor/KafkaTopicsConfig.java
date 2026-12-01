package com.philosophers.supervisor;

import com.philosophers.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Crée les topics de requêtes et de réponses au démarrage s'ils n'existent pas (transport KAFKA). */
@Configuration
@ConditionalOnProperty(name = "supervisor.transport", havingValue = "KAFKA")
public class KafkaTopicsConfig {

    @Bean
    public NewTopic forkRequestsTopic() {
        return TopicBuilder.name(Topics.FORK_REQUESTS).partitions(Topics.FORK_REQUESTS_PARTITIONS).replicas(1).build();
    }

    @Bean
    public NewTopic forkRepliesTopic() {
        return TopicBuilder.name(Topics.FORK_REPLIES).partitions(1).replicas(1).build();
    }
}
