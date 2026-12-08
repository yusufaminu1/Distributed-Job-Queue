package dev.jobqueue.worker;

import dev.jobqueue.config.JobQueueProperties;
import dev.jobqueue.core.BackoffPolicy;
import dev.jobqueue.core.Job;
import dev.jobqueue.core.JobRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One worker process's runtime. A worker:
 * <ol>
 *   <li>runs a poller thread that claims jobs in batches, only as many as it has free slots for;</li>
 *   <li>executes them on a fixed pool of {@code concurrency} threads;</li>
 *   <li>heartbeats: renews the lease of every job it is running, so long jobs are not reclaimed;</li>
 *   <li>reaps: requeues jobs whose lease expired because some (possibly other) worker died;</li>
 *   <li>on shutdown, stops claiming, lets in-flight jobs finish for a grace period, then
 *       hands back whatever is left.</li>
 * </ol>
 * Any number of workers, in one JVM or many, can share a database.
 */
public final class Worker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private static final int REAP_BATCH = 500;
    private static final int PURGE_BATCH = 5_000;
    private static final int MAX_ERROR_LENGTH = 4_000;

    private final String id;
    private final JobRepository repo;
    private final JobHandlerRegistry handlers;
    private final BackoffPolicy backoff;
    private final JobQueueProperties.Worker cfg;
    private final Duration retention;

    private final Semaphore freeSlots;
    private final Map<Long, Job> inFlight = new ConcurrentHashMap<>();
    private final ExecutorService executor;
    private final ScheduledExecutorService housekeeping;
    private volatile boolean running;
    private Thread poller;

    private final MeterRegistry meters;
    private final Counter succeeded;
    private final Counter retried;
    private final Counter deadLettered;
    private final Counter staleResults;

    public Worker(JobRepository repo, JobHandlerRegistry handlers, BackoffPolicy backoff,
                  JobQueueProperties.Worker cfg, Duration retention, MeterRegistry meters) {
        if (cfg.queues().isEmpty()) {
            throw new IllegalArgumentException("worker needs at least one queue");
        }
        this.id = cfg.id() != null && !cfg.id().isBlank() ? cfg.id() : defaultId();
        this.repo = repo;
        this.handlers = handlers;
        this.backoff = backoff;
        this.cfg = cfg;
        this.retention = retention;
        this.freeSlots = new Semaphore(cfg.concurrency());
        this.executor = Executors.newFixedThreadPool(cfg.concurrency(), named("jobqueue-exec-" + id));
        this.housekeeping = Executors.newSingleThreadScheduledExecutor(named("jobqueue-housekeeping-" + id));
        this.meters = meters;
        this.succeeded = outcomeCounter("succeeded");
        this.retried = outcomeCounter("retried");
        this.deadLettered = outcomeCounter("dead");
        this.staleResults = outcomeCounter("stale");
        meters.gauge("jobqueue.jobs.in_flight", inFlight, Map::size);
    }

    public String id() {
        return id;
    }

    public int inFlightCount() {
        return inFlight.size();
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        repo.registerWorker(id, hostname(), cfg.queues(), cfg.concurrency());
        poller = Thread.ofPlatform().name("jobqueue-poller-" + id).start(this::pollLoop);
        long hb = cfg.heartbeatInterval().toMillis();
        housekeeping.scheduleWithFixedDelay(this::heartbeat, hb, hb, TimeUnit.MILLISECONDS);
        long reap = cfg.reaperInterval().toMillis();
        housekeeping.scheduleWithFixedDelay(this::reap, reap, reap, TimeUnit.MILLISECONDS);
        log.info("worker {} started: queues={} concurrency={} batchSize={} lease={}",
                id, cfg.queues(), cfg.concurrency(), cfg.batchSize(), cfg.leaseDuration());
    }

    // ------------------------------------------------------------------ polling

    private void pollLoop() {
        List<String> queues = cfg.queues();
        int nextQueue = 0;
        while (running) {
            try {
                // Block until at least one slot is free, then take every free slot (up to a batch).
                freeSlots.acquire();
                int available = 1 + freeSlots.drainPermits();
                int want = Math.min(available, cfg.batchSize());
                freeSlots.release(available - want);

                List<Job> claimed = List.of();
                try {
                    // Round-robin over queues so a busy queue cannot starve the others.
                    for (int i = 0; i < queues.size() && claimed.isEmpty() && running; i++) {
                        String queue = queues.get(nextQueue);
                        nextQueue = (nextQueue + 1) % queues.size();
                        claimed = repo.claim(queue, id, want, cfg.leaseDuration());
                    }
                } finally {
                    freeSlots.release(want - claimed.size());
                }

                for (Job job : claimed) {
                    inFlight.put(job.id(), job);
                    executor.execute(() -> execute(job));
                }
                if (claimed.size() < want) {
                    // The queue is drained (or everything left is backing off): wait before polling again.
                    Thread.sleep(cfg.pollInterval().toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("worker {}: claiming failed, backing off: {}", id, e.toString());
                sleepQuietly(1_000);
            }
        }
    }

    // ---------------------------------------------------------------- executing

    private void execute(Job job) {
        Timer.Sample sample = Timer.start(meters);
        String outcome = "error";
        try {
            JobHandler handler = handlers.find(job.type())
                    .orElseThrow(() -> new NonRetryableException("no handler registered for job type '" + job.type() + "'"));
            handler.handle(job);
            outcome = "success";
            if (repo.complete(job, id)) {
                succeeded.increment();
            } else {
                staleResults.increment();
                log.warn("worker {}: job {} attempt {} finished after its lease was lost; result discarded",
                        id, job.id(), job.attempts());
            }
        } catch (Throwable t) {
            outcome = "failure";
            recordFailure(job, t);
        } finally {
            sample.stop(Timer.builder("jobqueue.job.duration").tag("type", job.type()).tag("outcome", outcome)
                    .register(meters));
            inFlight.remove(job.id());
            freeSlots.release();
        }
    }

    private void recordFailure(Job job, Throwable t) {
        boolean permanent = t instanceof NonRetryableException;
        boolean dead = permanent || job.isLastAttempt();
        Duration delay = dead ? Duration.ZERO : backoff.delayFor(job.attempts());
        try {
            if (!repo.fail(job, id, describe(t), delay, permanent)) {
                staleResults.increment();
                return;
            }
            if (dead) {
                deadLettered.increment();
                log.warn("worker {}: job {} ({}) dead-lettered after attempt {}/{}: {}",
                        id, job.id(), job.type(), job.attempts(), job.maxAttempts(), t.toString());
            } else {
                retried.increment();
                log.debug("worker {}: job {} attempt {}/{} failed, retrying in {}ms: {}",
                        id, job.id(), job.attempts(), job.maxAttempts(), delay.toMillis(), t.toString());
            }
        } catch (RuntimeException dbError) {
            // We could not record the failure. The lease will expire and the reaper will
            // requeue the job, so it is retried anyway (at-least-once).
            log.error("worker {}: could not record failure of job {}: {}", id, job.id(), dbError.toString());
        }
    }

    // ------------------------------------------------------------- housekeeping

    private void heartbeat() {
        try {
            repo.extendLeases(id, List.copyOf(inFlight.keySet()), cfg.leaseDuration());
            repo.heartbeatWorker(id);
        } catch (RuntimeException e) {
            log.warn("worker {}: heartbeat failed: {}", id, e.toString());
        }
    }

    private void reap() {
        try {
            int reaped = repo.reapExpiredLeases(REAP_BATCH);
            if (reaped > 0) {
                log.warn("worker {}: requeued {} job(s) with expired leases", id, reaped);
                meters.counter("jobqueue.jobs.lease_expired").increment(reaped);
            }
            repo.pruneWorkers(cfg.leaseDuration().multipliedBy(2));
            if (!retention.isZero()) {
                repo.purgeFinished(retention, PURGE_BATCH);
            }
        } catch (RuntimeException e) {
            log.warn("worker {}: reaper failed: {}", id, e.toString());
        }
    }

    // ----------------------------------------------------------------- shutdown

    /**
     * Graceful shutdown: stop claiming, give in-flight jobs {@code shutdownGracePeriod}
     * to finish (leases are still renewed meanwhile), then interrupt stragglers and
     * release their jobs so another worker can take them.
     */
    @Override
    public synchronized void close() {
        if (!running) {
            return;
        }
        running = false;
        log.info("worker {} stopping: {} job(s) in flight", id, inFlight.size());
        poller.interrupt();
        try {
            poller.join(5_000);
            executor.shutdown();
            if (!executor.awaitTermination(cfg.shutdownGracePeriod().toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("worker {}: {} job(s) still running after grace period; interrupting", id, inFlight.size());
                executor.shutdownNow();
                executor.awaitTermination(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
        housekeeping.shutdownNow();
        try {
            int released = repo.releaseLeases(id);
            if (released > 0) {
                log.info("worker {}: released {} unfinished job(s)", id, released);
            }
            repo.deregisterWorker(id);
        } catch (RuntimeException e) {
            log.warn("worker {}: could not release leases (they will expire instead): {}", id, e.toString());
        }
        log.info("worker {} stopped", id);
    }

    // ------------------------------------------------------------------ helpers

    private Counter outcomeCounter(String outcome) {
        return Counter.builder("jobqueue.jobs.processed").tag("outcome", outcome).register(meters);
    }

    private static String describe(Throwable t) {
        String s = t.getClass().getName() + (t.getMessage() == null ? "" : ": " + t.getMessage());
        return s.length() > MAX_ERROR_LENGTH ? s.substring(0, MAX_ERROR_LENGTH) : s;
    }

    private static String defaultId() {
        return hostname() + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown-host";
        }
    }

    private static java.util.concurrent.ThreadFactory named(String prefix) {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
