package dev.jobqueue.core;

import java.time.Instant;

public record JobAttempt(
        long id,
        long jobId,
        int attempt,
        String workerId,
        String outcome,
        String error,
        Instant startedAt,
        Instant finishedAt) {
}
