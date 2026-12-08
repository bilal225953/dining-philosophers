package com.philosophers.philosopher;

import org.springframework.data.jpa.repository.JpaRepository;

public interface PendingRequestRepository extends JpaRepository<PendingRequestEntity, String> {
}
