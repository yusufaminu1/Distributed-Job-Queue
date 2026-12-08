package dev.jobqueue.handlers;

import dev.jobqueue.core.Job;
import dev.jobqueue.worker.JobHandler;
import dev.jobqueue.worker.NonRetryableException;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Demo / load-test handler: sleeps, then fails at random. Payload fields (all optional):
 * <ul>
 *   <li>{@code durationMs}: how long the "work" takes (default 10)</li>
 *   <li>{@code failureRate}: chance in [0, 1] that an attempt throws a transient error (default 0)</li>
 *   <li>{@code permanent}: if true, the job fails with a non-retryable error and is dead-lettered at once</li>
 * </ul>
 */
@Component
public class SimulatedWorkHandler implements JobHandler {

    public static final String TYPE = "simulated";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void handle(Job job) throws InterruptedException {
        Map<String, Object> p = job.payload();
        if (Boolean.TRUE.equals(p.get("permanent"))) {
            throw new NonRetryableException("simulated permanent failure");
        }
        long durationMs = number(p.get("durationMs"), 10).longValue();
        double failureRate = number(p.get("failureRate"), 0).doubleValue();
        if (durationMs > 0) {
            Thread.sleep(durationMs);
        }
        if (ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new SimulatedTransientException("simulated transient failure (attempt " + job.attempts() + ")");
        }
    }

    private static Number number(Object value, Number fallback) {
        return value instanceof Number n ? n : fallback;
    }

    public static final class SimulatedTransientException extends RuntimeException {
        SimulatedTransientException(String message) {
            super(message, null, false, false); // no stack trace: these are expected and frequent
        }
    }
}
