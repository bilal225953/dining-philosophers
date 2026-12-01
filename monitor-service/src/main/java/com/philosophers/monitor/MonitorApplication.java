package com.philosophers.monitor;

import com.philosophers.common.LamportClock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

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
}
