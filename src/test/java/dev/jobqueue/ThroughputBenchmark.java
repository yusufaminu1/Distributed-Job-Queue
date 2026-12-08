package dev.jobqueue;

import com.zaxxer.hikari.HikariDataSource;
import dev.jobqueue.config.JobQueueProperties;
import dev.jobqueue.core.BackoffPolicy;
import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.JobStatus;
import dev.jobqueue.core.NewJob;
import dev.jobqueue.worker.JobHandlerRegistry;
import dev.jobqueue.worker.Worker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Load test: N workers (each with its own connection pool, as separate processes
 * would have) drain a backlog of jobs that fail transiently at a given rate.
 * Results go to stdout and target/benchmark-results.md.
 *
 * <pre>
 * ./mvnw test -Pbenchmark
 * ./mvnw test -Pbenchmark -Dbench.jobs=100000 -Dbench.workers=8 -Dbench.concurrency=16 \
 *     -Dbench.failureRate=0.2 -Dbench.workMs=5 -Dbench.maxAttempts=10
 * </pre>
 */
@Tag("benchmark")
class ThroughputBenchmark {

    private final int jobs = Integer.getInteger("bench.jobs", 100_000);
    private final int workerCount = Integer.getInteger("bench.workers", 8);
    private final int concurrency = Integer.getInteger("bench.concurrency", 16);
    private final int batchSize = Integer.getInteger("bench.batchSize", 32);
    private final double failureRate = Double.parseDouble(System.getProperty("bench.failureRate", "0.2"));
    private final long workMs = Long.getLong("bench.workMs", 5);
    private final int maxAttempts = Integer.getInteger("bench.maxAttempts", 10);

    @Test
    void drainBacklog() throws Exception {
        List<HikariDataSource> pools = new ArrayList<>();
        List<Worker> workers = new ArrayList<>();
        HikariDataSource adminDs = TestDatabase.pool(4);
        pools.add(adminDs);
        JobRepository admin = TestDatabase.repository(adminDs, maxAttempts);
        TestDatabase.truncate(adminDs);

        // 1. Enqueue the backlog in batches of 5k.
        long t0 = System.nanoTime();
        for (int from = 0; from < jobs; from += 5_000) {
            admin.enqueueBatch(IntStream.range(from, Math.min(jobs, from + 5_000))
                    .mapToObj(i -> NewJob.of("counted", Map.of("i", i)).withMaxAttempts(maxAttempts)).toList());
        }
        double enqueueSeconds = (System.nanoTime() - t0) / 1e9;
        JdbcClient.create(adminDs).sql("ANALYZE jobs").update();

        // 2. Start workers and time how long they take to drain it.
        DeliveryAudit.CountingHandler handler = new DeliveryAudit.CountingHandler(failureRate, workMs);
        BackoffPolicy backoff = new BackoffPolicy(Duration.ofMillis(50), Duration.ofSeconds(2), BackoffPolicy.Jitter.EQUAL);
        long start = System.nanoTime();
        for (int i = 0; i < workerCount; i++) {
            HikariDataSource ds = TestDatabase.pool(concurrency + 3);
            pools.add(ds);
            JobQueueProperties.Worker cfg = new JobQueueProperties.Worker(true, "bench-" + i, List.of("default"),
                    concurrency, batchSize, Duration.ofMillis(50), Duration.ofSeconds(30), Duration.ofSeconds(10),
                    Duration.ofSeconds(5), Duration.ofSeconds(5));
            Worker w = new Worker(TestDatabase.repository(ds, maxAttempts), new JobHandlerRegistry(List.of(handler)),
                    backoff, cfg, Duration.ZERO, new SimpleMeterRegistry());
            workers.add(w);
            w.start();
        }

        Map<JobStatus, Long> counts;
        long peakPerSecond = 0;
        long lastDone = 0;
        long lastTick = System.nanoTime();
        while (true) {
            Thread.sleep(1_000);
            counts = admin.countByStatus();
            long done = counts.get(JobStatus.SUCCEEDED) + counts.get(JobStatus.DEAD);
            long now = System.nanoTime();
            peakPerSecond = Math.max(peakPerSecond, (long) ((done - lastDone) / ((now - lastTick) / 1e9)));
            lastDone = done;
            lastTick = now;
            System.out.printf("  %,d / %,d done%n", done, jobs);
            if (counts.get(JobStatus.PENDING) == 0 && counts.get(JobStatus.RUNNING) == 0) {
                break;
            }
        }
        double drainSeconds = (System.nanoTime() - start) / 1e9;
        workers.forEach(Worker::close);

        long attempts = DeliveryAudit.recordedAttempts(adminDs);
        long duplicateClaims = DeliveryAudit.duplicateClaims(adminDs);
        long duplicateSuccesses = DeliveryAudit.duplicateSuccesses(adminDs);
        long ranTwice = handler.jobsRunMoreThanOnce();
        long succeeded = counts.get(JobStatus.SUCCEEDED);
        long dead = counts.get(JobStatus.DEAD);
        pools.forEach(HikariDataSource::close);

        String report = """
                ## Benchmark run %s

                | Setting | Value |
                |---|---|
                | Jobs | %,d |
                | Workers | %d (each with its own connection pool) |
                | Concurrency per worker | %d (total %d) |
                | Claim batch size | %d |
                | Simulated work per job | %d ms |
                | Transient failure rate per attempt | %.0f%% |
                | Max attempts | %d |
                | Backoff | 50ms base, 2s cap, equal jitter |
                | Machine | %d CPUs, %s; Postgres on the same machine |

                | Result | Value |
                |---|---|
                | Enqueue time | %.1f s (%,.0f jobs/s) |
                | Drain time | %.1f s |
                | **Throughput (jobs completed / drain time)** | **%,.0f jobs/s** |
                | Peak 1-second throughput | %,d jobs/s |
                | Attempts executed | %,d (%.2f per job) |
                | Succeeded | %,d |
                | Dead-lettered | %,d |
                | Same attempt claimed by two workers | %d |
                | Jobs recorded as succeeding twice | %d |
                | Jobs whose handler succeeded twice | %d |
                """.formatted(LocalDateTime.now().withNano(0), jobs, workerCount, concurrency,
                concurrency * workerCount, batchSize, workMs, failureRate * 100, maxAttempts,
                Runtime.getRuntime().availableProcessors(), System.getProperty("os.name"),
                enqueueSeconds, jobs / enqueueSeconds, drainSeconds, (succeeded + dead) / drainSeconds,
                peakPerSecond, attempts, (double) attempts / jobs, succeeded, dead,
                duplicateClaims, duplicateSuccesses, ranTwice);
        System.out.println(report);
        writeReport(report);

        assertThat(succeeded + dead).isEqualTo(jobs);
        assertThat(duplicateClaims).isZero();
        assertThat(duplicateSuccesses).isZero();
        assertThat(ranTwice).isZero();
    }

    private static void writeReport(String report) throws IOException {
        Path out = Path.of("target", "benchmark-results.md");
        Files.createDirectories(out.getParent());
        Files.writeString(out, report + System.lineSeparator(),
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }
}
