package dev.jobqueue.worker;

/** A failure that retrying cannot fix (bad input, unknown job type): the job is dead-lettered at once. */
public class NonRetryableException extends RuntimeException {

    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
