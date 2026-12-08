package dev.jobqueue;

import com.zaxxer.hikari.HikariDataSource;
import dev.jobqueue.config.JobQueueProperties;
import dev.jobqueue.core.BackoffPolicy;
import dev.jobqueue.core.Job;
import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.JobStatus;
import dev.jobqueue.core.NewJob;
import dev.jobqueue.worker.JobHandler;
import dev.jobqueue.worker.JobHandlerRegistry;
import dev.jobqueue.worker.Worker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs several {@link Worker}s, each with its own connection pool as separate
 * processes would have, against one real Postgres.
 */
class WorkerIntegrationTest {

    private final List<HikariDataSource> pools = new ArrayList<>();
    private final List<Worker> workers = new ArrayList<>();
    private HikariDataSource adminDs;
    private JobRepository admin;

    @BeforeEach
    void setUp() {
        adminDs = track(TestDatabase.pool(4));
        admin = TestDatabase.repository(adminDs, 10);
        TestDatabase.truncate(adminDs);
    }

    @AfterEach
    void tearDown() {
        workers.forEach(Worker::close);
        pools.forEach(HikariDataSource::close);
    }

    @Test
    void workersProcessEveryJobExactlyOnceDespiteTwentyPercentFailures() throws Exception {
        int jobs = 3_000;
        DeliveryAudit.CountingHandler handler = new DeliveryAudit.CountingHandler(0.20, 1);
        for (int i = 0; i < 4; i++) {
            startWorker("w" + i, 8, handler, Duration.ofSeconds(30));
        }

        admin.enqueueBatch(IntStream.range(0, jobs).mapToObj(i -> NewJob.of("counted", Map.of("i", i))).toList());
        awaitDrained(Duration.ofSeconds(60));

        Map<JobStatus, Long> counts = admin.countByStatus();
        assertThat(counts.get(JobStatus.SUCCEEDED)).isEqualTo(jobs);
        assertThat(counts.get(JobStatus.DEAD)).isZero();
        assertThat(handler.successfulRuns).hasSize(jobs);
        assertThat(handler.jobsRunMoreThanOnce()).isZero();
        assertThat(DeliveryAudit.duplicateClaims(adminDs)).isZero();
        assertThat(DeliveryAudit.duplicateSuccesses(adminDs)).isZero();
        assertThat(DeliveryAudit.recordedAttempts(adminDs)).isEqualTo(handler.invocations.sum());
        // With a 20% failure rate, some retries must have happened.
        assertThat(handler.invocations.sum()).isGreaterThan(jobs);
    }

    @Test
    void jobsHeldByACrashedWorkerAreRedelivered() throws Exception {
        admin.enqueueBatch(IntStream.range(0, 50).mapToObj(i -> NewJob.of("counted", Map.of())).toList());
        // A worker claims everything, then "crashes": it never completes, never heartbeats.
        List<Job> orphaned = admin.claim("default", "crashed-worker", 50, Duration.ofMillis(500));
        assertThat(orphaned).hasSize(50);

        DeliveryAudit.CountingHandler handler = new DeliveryAudit.CountingHandler(0, 0);
        startWorker("survivor", 8, handler, Duration.ofSeconds(30));
        awaitDrained(Duration.ofSeconds(30));

        assertThat(admin.countByStatus().get(JobStatus.SUCCEEDED)).isEqualTo(50);
        Long leaseExpiries = JdbcClient.create(adminDs)
                .sql("SELECT count(*) FROM job_attempts WHERE outcome = 'LEASE_EXPIRED' AND worker_id = 'crashed-worker'")
                .query(Long.class).single();
        assertThat(leaseExpiries).isEqualTo(50);
    }

    @Test
    void heartbeatsKeepLongJobsFromBeingStolen() throws Exception {
        // Lease is 1s but the job takes 3s: without heartbeats another worker would
        // reclaim it and run it a second time.
        DeliveryAudit.CountingHandler slow = new DeliveryAudit.CountingHandler(0, 3_000);
        startWorker("a", 1, slow, Duration.ofSeconds(1));
        startWorker("b", 1, slow, Duration.ofSeconds(1));
        admin.enqueue(NewJob.of("counted", Map.of()));

        awaitDrained(Duration.ofSeconds(20));

        assertThat(slow.invocations.sum()).isEqualTo(1);
        assertThat(admin.countByStatus().get(JobStatus.SUCCEEDED)).isEqualTo(1);
    }

    @Test
    void failingJobsEndUpInDeadLetterQueue() throws Exception {
        startWorker("w", 4, new DeliveryAudit.CountingHandler(1.0, 0), Duration.ofSeconds(30));
        long id = admin.enqueue(NewJob.of("counted", Map.of()).withMaxAttempts(3)).job().id();
        long unknown = admin.enqueue(NewJob.of("no-such-type", Map.of())).job().id();

        awaitDrained(Duration.ofSeconds(20));

        assertThat(admin.findById(id).orElseThrow().status()).isEqualTo(JobStatus.DEAD);
        assertThat(admin.attempts(id)).hasSize(3);
        Job unknownJob = admin.findById(unknown).orElseThrow();
        assertThat(unknownJob.status()).isEqualTo(JobStatus.DEAD);
        assertThat(unknownJob.attempts()).as("non-retryable: one attempt only").isEqualTo(1);
        assertThat(unknownJob.lastError()).contains("no handler");
    }

    @Test
    void gracefulShutdownReleasesUnfinishedJobs() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        JobHandler blocking = new JobHandler() {
            @Override
            public String type() {
                return "counted";
            }

            @Override
            public void handle(Job job) throws Exception {
                started.countDown();
                Thread.sleep(60_000);
            }
        };
        Worker w = startWorker("leaving", 1, blocking, Duration.ofMinutes(5));
        long id = admin.enqueue(NewJob.of("counted", Map.of())).job().id();
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        w.close(); // grace period is 1s in these tests, then the job is interrupted and handed back

        Job job = admin.findById(id).orElseThrow();
        assertThat(job.status()).isEqualTo(JobStatus.PENDING);
        assertThat(job.lockedBy()).isNull();
    }

    // ------------------------------------------------------------------ helpers

    private Worker startWorker(String id, int concurrency, JobHandler handler, Duration lease) {
        HikariDataSource ds = track(TestDatabase.pool(concurrency + 3));
        JobRepository repo = TestDatabase.repository(ds, 10);
        JobQueueProperties.Worker cfg = new JobQueueProperties.Worker(true, id, List.of("default"), concurrency, 16,
                Duration.ofMillis(20), lease, lease.dividedBy(3), Duration.ofMillis(200), Duration.ofSeconds(1));
        BackoffPolicy backoff = new BackoffPolicy(Duration.ofMillis(10), Duration.ofMillis(200), BackoffPolicy.Jitter.EQUAL);
        Worker worker = new Worker(repo, new JobHandlerRegistry(List.of(handler)), backoff, cfg, Duration.ZERO,
                new SimpleMeterRegistry());
        workers.add(worker);
        worker.start();
        return worker;
    }

    private void awaitDrained(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Map<JobStatus, Long> c = admin.countByStatus();
            if (c.get(JobStatus.PENDING) == 0 && c.get(JobStatus.RUNNING) == 0) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("queue not drained in " + timeout + ": " + admin.countByStatus());
    }

    private HikariDataSource track(HikariDataSource ds) {
        pools.add(ds);
        return ds;
    }
}
