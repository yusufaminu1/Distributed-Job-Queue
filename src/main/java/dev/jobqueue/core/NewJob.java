package dev.jobqueue.core;

import java.time.Duration;
import java.util.Map;

/** A job to enqueue. Null fields take defaults. */
public record NewJob(
        String type,
        Map<String, Object> payload,
        String queue,
        Integer priority,
        Integer maxAttempts,
        Duration delay,
        String idempotencyKey) {

    public static NewJob of(String type, Map<String, Object> payload) {
        return new NewJob(type, payload, null, null, null, null, null);
    }

    public NewJob withQueue(String queue) {
        return new NewJob(type, payload, queue, priority, maxAttempts, delay, idempotencyKey);
    }

    public NewJob withMaxAttempts(int maxAttempts) {
        return new NewJob(type, payload, queue, priority, maxAttempts, delay, idempotencyKey);
    }

    public NewJob withIdempotencyKey(String key) {
        return new NewJob(type, payload, queue, priority, maxAttempts, delay, key);
    }
}
