package com.philosophers.monitor;

import com.philosophers.common.EventType;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface EventRepository extends JpaRepository<EventEntity, Long> {

    /** Tous les événements d'un type, dans l'ordre (lamport, philosopherId). */
    List<EventEntity> findByTypeOrderByLamportAscPhilosopherIdAsc(EventType type);

    /** Les 20 derniers événements dans l'ordre (lamport, philosopherId) décroissant. */
    List<EventEntity> findTop20ByOrderByLamportDescPhilosopherIdDesc();

    boolean existsByRequestId(String requestId);
}
