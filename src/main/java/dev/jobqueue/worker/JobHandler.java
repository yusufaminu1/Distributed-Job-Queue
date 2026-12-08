package dev.jobqueue.worker;

import dev.jobqueue.core.Job;

/**
 * Executes one job type. Register an implementation as a Spring bean and workers
 * route jobs whose {@code type} matches {@link #type()} to it.
 *
 * <p>Delivery is at-least-once, so {@link #handle} can run more than once for the
 * same job (e.g. a worker finished the work but crashed before recording it).
 * Handlers should be idempotent: use {@link Job#id()} or the job's idempotency key
 * to deduplicate side effects downstream.
 *
 * <p>Return normally for success. Throw any exception to fail the attempt and
 * retry with backoff; throw {@link NonRetryableException} to send the job straight
 * to the dead-letter queue.
 */
public interface JobHandler {

    String type();

    void handle(Job job) throws Exception;
}
