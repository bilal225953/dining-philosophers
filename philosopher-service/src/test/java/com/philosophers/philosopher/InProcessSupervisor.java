package com.philosophers.philosopher;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.supervisor.ForkService;

/** Le vrai superviseur (ForkService) appelé directement, sans HTTP ni Eureka ni Resilience4j. */
class InProcessSupervisor extends SupervisorClient {

    final ForkService service;

    InProcessSupervisor(ForkService service) {
        super(null, null, null);
        this.service = service;
    }

    @Override
    public ForkReply check(int fork, ForkRequest request) {
        return service.check(fork, request);
    }

    @Override
    public ForkReply take(int fork, ForkRequest request) {
        return service.take(fork, request);
    }

    @Override
    public ForkReply release(int fork, ForkRequest request) {
        return service.release(fork, request);
    }

    @Override
    public ForkReply takePair(ForkRequest request) {
        return service.takePair(request);
    }

    @Override
    public ForkReply releasePair(ForkRequest request) {
        return service.releasePair(request);
    }

    @Override
    public ForkReply finished(ForkRequest request) {
        return service.finished(request);
    }
}
