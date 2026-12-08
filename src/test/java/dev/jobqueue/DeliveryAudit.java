package dev.jobqueue;

import dev.jobqueue.core.Job;
import dev.jobqueue.worker.JobHandler;
import org.springframework.jdbc.core.simple.JdbcClient;

import javax.sql.DataSource;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/** Helpers to check delivery guarantees after a run, from the handler's side and from the database's side. */
final class DeliveryAudit {

    private DeliveryAudit() {
    }

    /**
     * A handler that fails transiently with the given probability and counts, in
     * memory, how many times each job's work actually ran to success, independently of
     * what the queue recorded.
     */
    static final class CountingHandler implements JobHandler {
        final Map<Long, AtomicInteger> successfulRuns = new ConcurrentHashMap<>();
        final LongAdder invocations = new LongAdder();
        private final double failureRate;
        private final long workMillis;

        CountingHandler(double failureRate, long workMillis) {
            this.failureRate = failureRate;
            this.workMillis = workMillis;
        }

        @Override
        public String type() {
            return "counted";
        }

        @Override
        public void handle(Job job) throws Exception {
            invocations.increment();
            if (workMillis > 0) {
                Thread.sleep(workMillis);
            }
            if (ThreadLocalRandom.current().nextDouble() < failureRate) {
                throw new IllegalStateException("transient failure");
            }
            successfulRuns.computeIfAbsent(job.id(), k -> new AtomicInteger()).incrementAndGet();
        }

        long jobsRunMoreThanOnce() {
            return successfulRuns.values().stream().filter(n -> n.get() > 1).count();
        }
    }

    /** Jobs where the same attempt number was recorded twice, i.e. two workers held the same claim. */
    static long duplicateClaims(DataSource ds) {
        return JdbcClient.create(ds).sql("""
                SELECT count(*) FROM (
                    SELECT job_id, attempt FROM job_attempts GROUP BY job_id, attempt HAVING count(*) > 1) d
                """).query(Long.class).single();
    }

    /** Jobs recorded as succeeding more than once. */
    static long duplicateSuccesses(DataSource ds) {
        return JdbcClient.create(ds).sql("""
                SELECT count(*) FROM (
                    SELECT job_id FROM job_attempts WHERE outcome = 'SUCCEEDED' GROUP BY job_id HAVING count(*) > 1) d
                """).query(Long.class).single();
    }

    static long recordedAttempts(DataSource ds) {
        return JdbcClient.create(ds).sql("SELECT count(*) FROM job_attempts").query(Long.class).single();
    }
}
