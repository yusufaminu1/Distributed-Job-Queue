package dev.jobqueue.config;

import dev.jobqueue.core.BackoffPolicy;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.List;

/**
 * All tunables, bound from {@code jobqueue.*} (application.yml or env vars such as
 * {@code JOBQUEUE_WORKER_CONCURRENCY=32}).
 */
@ConfigurationProperties("jobqueue")
public record JobQueueProperties(
        @DefaultValue Worker worker,
        @DefaultValue Retry retry,
        @DefaultValue("10") int defaultMaxAttempts,
        /* Finished (SUCCEEDED/CANCELLED) jobs older than this are deleted. Zero disables. */
        @DefaultValue("7d") Duration retention) {

    public record Worker(
            /* Whether this process runs workers. The API-only deployment turns it off. */
            @DefaultValue("true") boolean enabled,
            /* Explicit worker id; defaults to hostname + random suffix. */
            String id,
            @DefaultValue("default") List<String> queues,
            /* Jobs executed in parallel by this process. */
            @DefaultValue("16") int concurrency,
            /* Most jobs claimed in one round trip. */
            @DefaultValue("32") int batchSize,
            /* How long to sleep when the queue is empty. */
            @DefaultValue("100ms") Duration pollInterval,
            /* Visibility timeout: a claimed job is invisible to others this long unless the lease is renewed. */
            @DefaultValue("30s") Duration leaseDuration,
            @DefaultValue("10s") Duration heartbeatInterval,
            @DefaultValue("5s") Duration reaperInterval,
            /* How long shutdown waits for in-flight jobs before handing them back. */
            @DefaultValue("20s") Duration shutdownGracePeriod) {
    }

    public record Retry(
            @DefaultValue("1s") Duration baseDelay,
            @DefaultValue("5m") Duration maxDelay,
            @DefaultValue("EQUAL") BackoffPolicy.Jitter jitter) {

        public BackoffPolicy toPolicy() {
            return new BackoffPolicy(baseDelay, maxDelay, jitter);
        }
    }
}
