package dev.jobqueue;

import com.zaxxer.hikari.HikariDataSource;
import dev.jobqueue.core.Job;
import dev.jobqueue.core.JobAttempt;
import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.JobStatus;
import dev.jobqueue.core.NewJob;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class JobRepositoryTest {

    private static final Duration LEASE = Duration.ofSeconds(30);

    private static HikariDataSource ds;
    private static JobRepository repo;
    private static JdbcClient sql;

    @BeforeAll
    static void setUp() {
        ds = TestDatabase.pool(40);
        repo = TestDatabase.repository(ds, 3);
        sql = JdbcClient.create(ds);
    }

    @AfterAll
    static void tearDown() {
        ds.close();
    }

    @BeforeEach
    void clean() {
        TestDatabase.truncate(ds);
    }

    @Test
    void enqueueStoresJobWithDefaults() {
        Job job = repo.enqueue(NewJob.of("email", Map.of("to", "a@example.com"))).job();

        assertThat(job.status()).isEqualTo(JobStatus.PENDING);
        assertThat(job.queue()).isEqualTo("default");
        assertThat(job.attempts()).isZero();
        assertThat(job.maxAttempts()).isEqualTo(3);
        assertThat(job.payload()).containsEntry("to", "a@example.com");
    }

    @Test
    void idempotencyKeyPreventsDuplicates() {
        NewJob job = NewJob.of("charge", Map.of("cents", 500)).withIdempotencyKey("order-42");

        JobRepository.EnqueueResult first = repo.enqueue(job);
        JobRepository.EnqueueResult second = repo.enqueue(job);
        List<Long> batch = repo.enqueueBatch(List.of(job, NewJob.of("charge", Map.of())));

        assertThat(first.created()).isTrue();
        assertThat(second.created()).isFalse();
        assertThat(second.job().id()).isEqualTo(first.job().id());
        assertThat(batch).hasSize(1); // only the job without a key was inserted
        assertThat(repo.countByStatus().get(JobStatus.PENDING)).isEqualTo(2);
    }

    @Test
    void delayedJobsAreNotClaimedEarly() {
        repo.enqueue(new NewJob("later", Map.of(), null, null, null, Duration.ofHours(1), null));
        assertThat(repo.claim("default", "w1", 10, LEASE)).isEmpty();
    }

    @Test
    void claimRespectsQueueAndPriority() {
        repo.enqueue(NewJob.of("a", Map.of()).withQueue("other"));
        long low = repo.enqueue(NewJob.of("low", Map.of())).job().id();
        long high = repo.enqueue(new NewJob("high", Map.of(), null, 10, null, null, null)).job().id();

        List<Job> claimed = repo.claim("default", "w1", 10, LEASE);

        assertThat(claimed).extracting(Job::id).containsExactly(high, low);
        assertThat(claimed).allSatisfy(j -> {
            assertThat(j.status()).isEqualTo(JobStatus.RUNNING);
            assertThat(j.attempts()).isEqualTo(1);
            assertThat(j.lockedBy()).isEqualTo("w1");
            assertThat(j.lockedUntil()).isNotNull();
        });
    }

    /**
     * The core guarantee: 16 threads race to claim 5,000 jobs. Every job must be
     * claimed exactly once, by exactly one claimer.
     */
    @Test
    void concurrentClaimersNeverGetTheSameJob() throws Exception {
        int jobs = 5_000;
        int claimers = 16;
        repo.enqueueBatch(IntStream.range(0, jobs).mapToObj(i -> NewJob.of("t", Map.of("i", i))).toList());

        Map<Long, String> owner = new ConcurrentHashMap<>();
        List<Long> duplicates = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(claimers)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int c = 0; c < claimers; c++) {
                String worker = "w" + c;
                futures.add(pool.submit(() -> {
                    start.await();
                    List<Job> batch;
                    while (!(batch = repo.claim("default", worker, 25, LEASE)).isEmpty()) {
                        for (Job j : batch) {
                            if (owner.putIfAbsent(j.id(), worker) != null) {
                                duplicates.add(j.id());
                            }
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(duplicates).isEmpty();
        assertThat(owner).hasSize(jobs);
        assertThat(new HashSet<>(owner.values())).hasSizeGreaterThan(1); // work really was shared
        assertThat(repo.countByStatus().get(JobStatus.RUNNING)).isEqualTo(jobs);
    }

    @Test
    void completeRecordsSuccess() {
        repo.enqueue(NewJob.of("t", Map.of()));
        Job job = repo.claim("default", "w1", 1, LEASE).getFirst();

        assertThat(repo.complete(job, "w1")).isTrue();

        Job done = repo.findById(job.id()).orElseThrow();
        assertThat(done.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(done.lockedBy()).isNull();
        assertThat(done.finishedAt()).isNotNull();
        assertThat(repo.attempts(job.id())).singleElement()
                .satisfies(a -> assertThat(a.outcome()).isEqualTo("SUCCEEDED"));
    }

    @Test
    void failureSchedulesRetryWithBackoffThenDeadLetters() {
        repo.enqueue(NewJob.of("t", Map.of()).withMaxAttempts(2));

        Job first = repo.claim("default", "w1", 1, LEASE).getFirst();
        assertThat(repo.fail(first, "w1", "boom 1", Duration.ofSeconds(60), false)).isTrue();

        Job afterFirst = repo.findById(first.id()).orElseThrow();
        assertThat(afterFirst.status()).isEqualTo(JobStatus.PENDING);
        assertThat(afterFirst.lastError()).isEqualTo("boom 1");
        assertThat(afterFirst.runAt()).isAfter(afterFirst.updatedAt().plusSeconds(59));
        assertThat(repo.claim("default", "w1", 1, LEASE)).as("backing off, not claimable yet").isEmpty();

        makeRunnableNow(first.id());
        Job second = repo.claim("default", "w2", 1, LEASE).getFirst();
        assertThat(second.attempts()).isEqualTo(2);
        assertThat(repo.fail(second, "w2", "boom 2", Duration.ofSeconds(60), false)).isTrue();

        Job dead = repo.findById(first.id()).orElseThrow();
        assertThat(dead.status()).isEqualTo(JobStatus.DEAD);
        assertThat(dead.finishedAt()).isNotNull();
        assertThat(repo.attempts(first.id())).extracting(JobAttempt::outcome).containsExactly("FAILED", "FAILED");
    }

    @Test
    void permanentFailureDeadLettersImmediately() {
        repo.enqueue(NewJob.of("t", Map.of()).withMaxAttempts(10));
        Job job = repo.claim("default", "w1", 1, LEASE).getFirst();

        repo.fail(job, "w1", "bad input", Duration.ofSeconds(1), true);

        assertThat(repo.findById(job.id()).orElseThrow().status()).isEqualTo(JobStatus.DEAD);
    }

    /**
     * Worker A claims a job, then stalls past its lease. The reaper hands the job to
     * worker B. When A wakes up and tries to record its result, the fence
     * (locked_by + attempt number) rejects it, so B's attempt is authoritative.
     */
    @Test
    void expiredLeaseIsReapedAndStaleWorkerIsFencedOff() {
        repo.enqueue(NewJob.of("t", Map.of()));
        Job byA = repo.claim("default", "A", 1, LEASE).getFirst();

        expireLease(byA.id());
        assertThat(repo.reapExpiredLeases(100)).isEqualTo(1);

        Job reaped = repo.findById(byA.id()).orElseThrow();
        assertThat(reaped.status()).isEqualTo(JobStatus.PENDING);
        assertThat(reaped.lastError()).contains("lease expired").contains("A");

        Job byB = repo.claim("default", "B", 1, LEASE).getFirst();
        assertThat(byB.attempts()).isEqualTo(2);

        assertThat(repo.complete(byA, "A")).as("stale worker must be fenced off").isFalse();
        assertThat(repo.fail(byA, "A", "late", Duration.ZERO, false)).isFalse();
        assertThat(repo.complete(byB, "B")).isTrue();

        assertThat(repo.attempts(byA.id())).extracting(JobAttempt::outcome)
                .containsExactly("LEASE_EXPIRED", "SUCCEEDED");
    }

    @Test
    void heartbeatKeepsLeaseAlive() {
        repo.enqueue(NewJob.of("t", Map.of()));
        Job job = repo.claim("default", "w1", 1, Duration.ofSeconds(1)).getFirst();

        assertThat(repo.extendLeases("w1", List.of(job.id()), Duration.ofMinutes(5))).isEqualTo(1);
        assertThat(repo.extendLeases("someone-else", List.of(job.id()), Duration.ofMinutes(5))).isZero();
        assertThat(repo.findById(job.id()).orElseThrow().lockedUntil())
                .isAfter(java.time.Instant.now().plusSeconds(200));
    }

    @Test
    void reaperDeadLettersJobsOutOfAttempts() {
        repo.enqueue(NewJob.of("t", Map.of()).withMaxAttempts(1));
        Job job = repo.claim("default", "w1", 1, LEASE).getFirst();
        expireLease(job.id());

        repo.reapExpiredLeases(100);

        assertThat(repo.findById(job.id()).orElseThrow().status()).isEqualTo(JobStatus.DEAD);
    }

    @Test
    void releaseLeasesHandsJobsBackOnShutdown() {
        repo.enqueueBatch(List.of(NewJob.of("t", Map.of()), NewJob.of("t", Map.of())));
        repo.claim("default", "w1", 2, LEASE);

        assertThat(repo.releaseLeases("w1")).isEqualTo(2);
        assertThat(repo.claim("default", "w2", 10, LEASE)).hasSize(2);
    }

    @Test
    void deadJobsCanBeReplayed() {
        repo.enqueue(NewJob.of("t", Map.of()).withMaxAttempts(1));
        Job job = repo.claim("default", "w1", 1, LEASE).getFirst();
        repo.fail(job, "w1", "boom", Duration.ZERO, false);

        assertThat(repo.replayDead(job.id(), 2)).isTrue();
        Job replayed = repo.findById(job.id()).orElseThrow();
        assertThat(replayed.status()).isEqualTo(JobStatus.PENDING);
        assertThat(replayed.maxAttempts()).isEqualTo(3);

        Job retry = repo.claim("default", "w1", 1, LEASE).getFirst();
        assertThat(retry.attempts()).isEqualTo(2); // attempt numbers keep counting
        assertThat(repo.replayDead(job.id(), 2)).as("not dead any more").isFalse();
    }

    @Test
    void onlyPendingJobsCanBeCancelled() {
        long a = repo.enqueue(NewJob.of("t", Map.of())).job().id();
        long b = repo.enqueue(NewJob.of("t", Map.of())).job().id();
        repo.claim("default", "w1", 1, LEASE); // claims a

        assertThat(repo.cancel(a)).isFalse();
        assertThat(repo.cancel(b)).isTrue();
        assertThat(repo.findById(b).orElseThrow().status()).isEqualTo(JobStatus.CANCELLED);
    }

    @Test
    void statsReportCountsAndWorkers() {
        repo.enqueueBatch(List.of(NewJob.of("t", Map.of()), NewJob.of("t", Map.of()).withQueue("q2")));
        repo.registerWorker("w1", "host", List.of("default"), 4);
        Job job = repo.claim("default", "w1", 1, LEASE).getFirst();
        repo.complete(job, "w1");

        var stats = repo.stats();
        assertThat(stats.byStatus()).containsEntry(JobStatus.SUCCEEDED, 1L).containsEntry(JobStatus.PENDING, 1L);
        assertThat(stats.succeededLastMinute()).isEqualTo(1);
        assertThat(stats.workers()).singleElement().satisfies(w -> assertThat(w.id()).isEqualTo("w1"));
        assertThat(stats.queues()).hasSize(2);
    }

    private static void makeRunnableNow(long id) {
        sql.sql("UPDATE jobs SET run_at = now() WHERE id = :id").param("id", id).update();
    }

    private static void expireLease(long id) {
        sql.sql("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = :id").param("id", id).update();
    }
}
