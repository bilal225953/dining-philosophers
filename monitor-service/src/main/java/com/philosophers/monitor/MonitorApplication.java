package com.philosophers.monitor;

import com.philosophers.common.LamportClock;
import java.time.Duration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.RestTemplate;

@SpringBootApplication
public class MonitorApplication {

    public static void main(String[] args) {
        SpringApplication.run(MonitorApplication.class, args);
    }

    /** Horloge de Lamport du moniteur : elle suit les horloges reçues des philosophes. */
    @Bean
    public LamportClock lamportClock() {
        return new LamportClock();
    }

    /** Pour lire l'état du superviseur. Délais courts : la page se recharge chaque seconde. */
    @Bean
    public RestTemplate restTemplate(RestTemplateBuilder builder) {
        return builder
                .connectTimeout(Duration.ofMillis(300))
                .readTimeout(Duration.ofMillis(500))
                .build();
    }
}
