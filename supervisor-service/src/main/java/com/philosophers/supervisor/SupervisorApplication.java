package com.philosophers.supervisor;

import com.philosophers.common.LamportClock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@EnableConfigurationProperties(SupervisorProperties.class)
public class SupervisorApplication {

    public static void main(String[] args) {
        SpringApplication.run(SupervisorApplication.class, args);
    }

    /** Horloge de Lamport du superviseur : max + 1 à chaque requête reçue. */
    @Bean
    public LamportClock lamportClock() {
        return new LamportClock();
    }
}
