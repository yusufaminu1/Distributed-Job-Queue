package dev.jobqueue.core;

import java.time.Instant;
import java.util.Map;

public record Job(
        long id,
        String queue,
        String type,
        Map<String, Object> payload,
        JobStatus status,
        int priority,
        /* Attempts started so far; while RUNNING, this is the current attempt and acts as the fencing token. */
        int attempts,
        int maxAttempts,
        Instant runAt,
        String lockedBy,
        Instant lockedUntil,
        String lastError,
        String idempotencyKey,
        Instant createdAt,
        Instant updatedAt,
        Instant startedAt,
        Instant finishedAt) {

    public boolean isLastAttempt() {
        return attempts >= maxAttempts;
    }
}
