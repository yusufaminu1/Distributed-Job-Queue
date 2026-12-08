package dev.jobqueue.core;

public enum JobStatus {
    /** Waiting to run, possibly not before {@code run_at} (scheduled or backing off). */
    PENDING,
    /** Claimed by a worker that holds a lease until {@code locked_until}. */
    RUNNING,
    SUCCEEDED,
    /** Out of attempts, or failed permanently: this is the dead-letter queue. */
    DEAD,
    CANCELLED
}
