package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.springframework.boot.SpringApplication;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.http.client.ClientHttpRequestFactoryBuilder;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;

/** Une seule application, lancée N fois avec philosopher.id différent. */
@SpringBootApplication
@EnableConfigurationProperties(PhilosopherProperties.class)
public class PhilosopherApplication {

    public static void main(String[] args) {
        SpringApplication.run(PhilosopherApplication.class, args);
    }

    @Bean
    public LamportClock lamportClock() {
        return new LamportClock();
    }

    /**
     * RestTemplate avec des délais maximum : un service lent (superviseur, moniteur ou autre
     * philosophe) ne bloque pas le philosophe. Un délai dépassé compte comme un échec pour @Retry.
     *
     * Le client HTTP sous-jacent (Apache HttpClient 5) réessaie de lui-même une réponse 503 au bout
     * d'1 s, en dessous de Resilience4j. On le désactive : seul @Retry réessaie, avec les attentes
     * configurées (sans cela, mesuré avec le profil chaos, chaque 503 coûtait 1 s de plus).
     */
    @Bean
    public RestTemplate restTemplate(RestTemplateBuilder builder,
                                     @Value("${philosopher.connect-timeout-ms:2000}") long connectTimeoutMs,
                                     @Value("${philosopher.read-timeout-ms:3000}") long readTimeoutMs) {
        return builder
                .requestFactoryBuilder(ClientHttpRequestFactoryBuilder.httpComponents()
                        .withHttpClientCustomizer(HttpClientBuilder::disableAutomaticRetries))
                .connectTimeout(Duration.ofMillis(connectTimeoutMs))
                .readTimeout(Duration.ofMillis(readTimeoutMs))
                .build();
    }
}
