package dev.jobqueue.core;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Every state transition of a job is one SQL statement here. Postgres is the only
 * coordinator: there are no in-memory locks, so any number of worker processes can
 * share one database.
 *
 * <p>Transitions out of RUNNING are <em>fenced</em> on {@code (locked_by, attempts)}: a
 * worker whose lease expired (and whose job was handed to someone else) cannot
 * overwrite the newer attempt's result.
 */
public class JobRepository {

    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() { };

    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final int defaultMaxAttempts;
    private final RowMapper<Job> jobMapper = this::mapJob;

    public JobRepository(JdbcClient jdbc, JsonMapper json, int defaultMaxAttempts) {
        this.jdbc = jdbc;
        this.json = json;
        this.defaultMaxAttempts = defaultMaxAttempts;
    }

    // ------------------------------------------------------------------ enqueue

    public record EnqueueResult(Job job, boolean created) {
    }

    /**
     * Inserts a job. With an idempotency key, enqueueing the same key twice returns
     * the existing job instead of creating a duplicate.
     */
    public EnqueueResult enqueue(NewJob job) {
        validate(job);
        Optional<Job> inserted = jdbc.sql("""
                        INSERT INTO jobs (queue, type, payload, priority, max_attempts, run_at, idempotency_key)
                        VALUES (:queue, :type, :payload::jsonb, :priority, :maxAttempts,
                                now() + make_interval(secs => :delaySeconds), :idempotencyKey)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING *
                        """)
                .param("queue", queueOf(job))
                .param("type", job.type())
                .param("payload", toJson(job.payload()))
                .param("priority", job.priority() == null ? 0 : job.priority())
                .param("maxAttempts", maxAttemptsOf(job))
                .param("delaySeconds", delaySecondsOf(job))
                .param("idempotencyKey", job.idempotencyKey())
                .query(jobMapper)
                .optional();
        if (inserted.isPresent()) {
            return new EnqueueResult(inserted.get(), true);
        }
        Job existing = jdbc.sql("SELECT * FROM jobs WHERE idempotency_key = :key")
                .param("key", job.idempotencyKey())
                .query(jobMapper)
                .single();
        return new EnqueueResult(existing, false);
    }

    /**
     * Inserts many jobs in one statement by passing them as a JSON array and
     * expanding it server-side with {@code jsonb_to_recordset}. Jobs whose idempotency
     * key already exists are skipped. Returns the ids of the jobs created.
     */
    public List<Long> enqueueBatch(List<NewJob> jobs) {
        if (jobs.isEmpty()) {
            return List.of();
        }
        List<Map<String, Object>> rows = new ArrayList<>(jobs.size());
        for (NewJob job : jobs) {
            validate(job);
            Map<String, Object> row = new HashMap<>();
            row.put("queue", queueOf(job));
            row.put("type", job.type());
            row.put("payload", job.payload() == null ? Map.of() : job.payload());
            row.put("priority", job.priority() == null ? 0 : job.priority());
            row.put("max_attempts", maxAttemptsOf(job));
            row.put("delay_seconds", delaySecondsOf(job));
            row.put("idempotency_key", job.idempotencyKey());
            rows.add(row);
        }
        return jdbc.sql("""
                        INSERT INTO jobs (queue, type, payload, priority, max_attempts, run_at, idempotency_key)
                        SELECT x.queue, x.type, x.payload, x.priority, x.max_attempts,
                               now() + make_interval(secs => x.delay_seconds), x.idempotency_key
                        FROM jsonb_to_recordset(:rows::jsonb) AS x(
                            queue text, type text, payload jsonb, priority int, max_attempts int,
                            delay_seconds float8, idempotency_key text)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING id
                        """)
                .param("rows", json.writeValueAsString(rows))
                .query(Long.class)
                .list();
    }

    // -------------------------------------------------------------------- claim

    /**
     * Atomically claims up to {@code limit} runnable jobs from a queue.
     *
     * <p>{@code FOR UPDATE SKIP LOCKED} is what makes this safe with many workers: the
     * inner SELECT row-locks the jobs it picks, and concurrent claimers skip rows that
     * are already locked instead of blocking on them or picking them too. Each job is
     * handed to exactly one claimer, and claimers never wait on one another.
     *
     * <p>Claiming increments {@code attempts} (the fencing token) and sets a lease
     * ({@code locked_until}). If the worker dies, the lease runs out and the reaper
     * makes the job visible again: this is what gives at-least-once delivery.
     */
    public List<Job> claim(String queue, String workerId, int limit, Duration lease) {
        return jdbc.sql("""
                        WITH next AS (
                            SELECT id FROM jobs
                            WHERE status = 'PENDING' AND queue = :queue AND run_at <= now()
                            ORDER BY priority DESC, run_at, id
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE jobs j
                        SET status = 'RUNNING',
                            attempts = j.attempts + 1,
                            locked_by = :workerId,
                            locked_until = now() + make_interval(secs => :leaseSeconds),
                            started_at = now(),
                            updated_at = now()
                        FROM next
                        WHERE j.id = next.id
                        RETURNING j.*
                        """)
                .param("queue", queue)
                .param("limit", limit)
                .param("workerId", workerId)
                .param("leaseSeconds", seconds(lease))
                .query(jobMapper)
                .list();
    }

    // ---------------------------------------------------------------- complete

    /**
     * Marks the job succeeded and records the attempt. Returns false if this worker
     * no longer holds the job (its lease expired and the job was reclaimed): the
     * result is then discarded, since a newer attempt owns the job.
     */
    public boolean complete(Job job, String workerId) {
        int rows = jdbc.sql("""
                        WITH done AS (
                            UPDATE jobs
                            SET status = 'SUCCEEDED', locked_by = NULL, locked_until = NULL,
                                last_error = NULL, finished_at = now(), updated_at = now()
                            WHERE id = :id AND status = 'RUNNING' AND locked_by = :workerId AND attempts = :attempt
                            RETURNING id, attempts, started_at
                        )
                        INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, started_at)
                        SELECT id, attempts, :workerId, 'SUCCEEDED', started_at FROM done
                        """)
                .param("id", job.id())
                .param("workerId", workerId)
                .param("attempt", job.attempts())
                .update();
        return rows == 1;
    }

    /**
     * Records a failed attempt. The job goes back to PENDING with {@code run_at}
     * pushed out by {@code retryDelay}, or to DEAD (the dead-letter queue) if it was
     * the last attempt or {@code permanent} is set. Fenced like {@link #complete}.
     */
    public boolean fail(Job job, String workerId, String error, Duration retryDelay, boolean permanent) {
        int rows = jdbc.sql("""
                        WITH failed AS (
                            UPDATE jobs
                            SET status = CASE WHEN :permanent OR attempts >= max_attempts THEN 'DEAD' ELSE 'PENDING' END,
                                run_at = CASE WHEN :permanent OR attempts >= max_attempts THEN run_at
                                              ELSE now() + make_interval(secs => :delaySeconds) END,
                                finished_at = CASE WHEN :permanent OR attempts >= max_attempts THEN now() END,
                                locked_by = NULL, locked_until = NULL,
                                last_error = :error, updated_at = now()
                            WHERE id = :id AND status = 'RUNNING' AND locked_by = :workerId AND attempts = :attempt
                            RETURNING id, attempts, started_at
                        )
                        INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, error, started_at)
                        SELECT id, attempts, :workerId, 'FAILED', :error, started_at FROM failed
                        """)
                .param("id", job.id())
                .param("workerId", workerId)
                .param("attempt", job.attempts())
                .param("error", error)
                .param("delaySeconds", seconds(retryDelay))
                .param("permanent", permanent)
                .update();
        return rows == 1;
    }

    // ------------------------------------------------------------------ leases

    /** Heartbeat: pushes out the lease of jobs this worker is still running. */
    public int extendLeases(String workerId, Collection<Long> jobIds, Duration lease) {
        if (jobIds.isEmpty()) {
            return 0;
        }
        return jdbc.sql("""
                        UPDATE jobs SET locked_until = now() + make_interval(secs => :leaseSeconds)
                        WHERE id IN (:ids) AND status = 'RUNNING' AND locked_by = :workerId
                        """)
                .param("leaseSeconds", seconds(lease))
                .param("ids", jobIds)
                .param("workerId", workerId)
                .update();
    }

    /**
     * Finds RUNNING jobs whose lease has run out (their worker crashed, hung or lost
     * its database connection) and makes them visible again, or dead-letters them if
     * they are out of attempts. Safe to run from every worker at once: SKIP LOCKED
     * divides the expired jobs between concurrent reapers.
     */
    public int reapExpiredLeases(int limit) {
        return jdbc.sql("""
                        WITH expired AS (
                            SELECT id, locked_by FROM jobs
                            WHERE status = 'RUNNING' AND locked_until < now()
                            ORDER BY locked_until
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        ),
                        reaped AS (
                            UPDATE jobs j
                            SET status = CASE WHEN j.attempts >= j.max_attempts THEN 'DEAD' ELSE 'PENDING' END,
                                finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
                                run_at = now(),
                                last_error = 'lease expired: worker ' || expired.locked_by || ' stopped heartbeating',
                                locked_by = NULL, locked_until = NULL, updated_at = now()
                            FROM expired
                            WHERE j.id = expired.id
                            RETURNING j.id, j.attempts, j.started_at, expired.locked_by AS worker_id, j.last_error
                        )
                        INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, error, started_at)
                        SELECT id, attempts, worker_id, 'LEASE_EXPIRED', last_error, started_at FROM reaped
                        """)
                .param("limit", limit)
                .update();
    }

    /**
     * On shutdown: hands back jobs this worker claimed but did not finish, so other
     * workers can pick them up at once instead of waiting for the lease to expire.
     */
    public int releaseLeases(String workerId) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'PENDING', run_at = now(), locked_by = NULL, locked_until = NULL,
                                        last_error = 'released: worker ' || :workerId || ' shut down', updated_at = now()
                        WHERE status = 'RUNNING' AND locked_by = :workerId
                        """)
                .param("workerId", workerId)
                .update();
    }

    // ------------------------------------------------------------------ workers

    public void registerWorker(String id, String hostname, List<String> queues, int concurrency) {
        jdbc.sql("""
                        INSERT INTO workers (id, hostname, queues, concurrency) VALUES (:id, :hostname, :queues, :concurrency)
                        ON CONFLICT (id) DO UPDATE SET last_heartbeat = now()
                        """)
                .param("id", id)
                .param("hostname", hostname)
                .param("queues", String.join(",", queues))
                .param("concurrency", concurrency)
                .update();
    }

    public void heartbeatWorker(String id) {
        jdbc.sql("UPDATE workers SET last_heartbeat = now() WHERE id = :id").param("id", id).update();
    }

    public void deregisterWorker(String id) {
        jdbc.sql("DELETE FROM workers WHERE id = :id").param("id", id).update();
    }

    /** Drops registrations of workers that stopped heartbeating long ago (crashed without deregistering). */
    public int pruneWorkers(Duration staleAfter) {
        return jdbc.sql("DELETE FROM workers WHERE last_heartbeat < now() - make_interval(secs => :secs)")
                .param("secs", seconds(staleAfter))
                .update();
    }

    /** Retention: deletes finished jobs (and, by cascade, their attempts) older than the cutoff. */
    public int purgeFinished(Duration olderThan, int limit) {
        return jdbc.sql("""
                        DELETE FROM jobs WHERE id IN (
                            SELECT id FROM jobs
                            WHERE status IN ('SUCCEEDED', 'CANCELLED')
                              AND finished_at < now() - make_interval(secs => :secs)
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED)
                        """)
                .param("secs", seconds(olderThan))
                .param("limit", limit)
                .update();
    }

    // --------------------------------------------------------- admin / queries

    public Optional<Job> findById(long id) {
        return jdbc.sql("SELECT * FROM jobs WHERE id = :id").param("id", id).query(jobMapper).optional();
    }

    public List<JobAttempt> attempts(long jobId) {
        return jdbc.sql("SELECT * FROM job_attempts WHERE job_id = :id ORDER BY attempt, id")
                .param("id", jobId)
                .query((rs, n) -> new JobAttempt(
                        rs.getLong("id"), rs.getLong("job_id"), rs.getInt("attempt"), rs.getString("worker_id"),
                        rs.getString("outcome"), rs.getString("error"),
                        instant(rs, "started_at"), instant(rs, "finished_at")))
                .list();
    }

    /** Newest first, with keyset pagination: pass the smallest id seen as {@code beforeId}. */
    public List<Job> list(JobStatus status, String queue, String type, Long beforeId, int limit) {
        return jdbc.sql("""
                        SELECT * FROM jobs
                        WHERE (CAST(:status AS text) IS NULL OR status = :status)
                          AND (CAST(:queue AS text) IS NULL OR queue = :queue)
                          AND (CAST(:type AS text) IS NULL OR type = :type)
                          AND (CAST(:beforeId AS bigint) IS NULL OR id < :beforeId)
                        ORDER BY id DESC
                        LIMIT :limit
                        """)
                .param("status", status == null ? null : status.name())
                .param("queue", queue)
                .param("type", type)
                .param("beforeId", beforeId)
                .param("limit", limit)
                .query(jobMapper)
                .list();
    }

    /** Cancels a job that has not started yet. */
    public boolean cancel(long id) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'CANCELLED', finished_at = now(), updated_at = now()
                        WHERE id = :id AND status = 'PENDING'
                        """)
                .param("id", id)
                .update() == 1;
    }

    /**
     * Replays a dead-lettered job: back to PENDING with {@code additionalAttempts} more
     * tries. Attempt numbers keep counting up, so the history stays unambiguous.
     */
    public boolean replayDead(long id, int additionalAttempts) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'PENDING', run_at = now(), finished_at = NULL,
                                        max_attempts = attempts + :extra, updated_at = now()
                        WHERE id = :id AND status = 'DEAD'
                        """)
                .param("id", id)
                .param("extra", additionalAttempts)
                .update() == 1;
    }

    /** Replays every dead job, optionally only those of one queue. */
    public int replayAllDead(String queue, int additionalAttempts) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'PENDING', run_at = now(), finished_at = NULL,
                                        max_attempts = attempts + :extra, updated_at = now()
                        WHERE status = 'DEAD' AND (CAST(:queue AS text) IS NULL OR queue = :queue)
                        """)
                .param("queue", queue)
                .param("extra", additionalAttempts)
                .update();
    }

    public QueueStats stats() {
        Map<JobStatus, Long> byStatus = new EnumMap<>(JobStatus.class);
        for (JobStatus s : JobStatus.values()) {
            byStatus.put(s, 0L);
        }
        List<QueueStats.QueueRow> rows = jdbc.sql("SELECT queue, status, count(*) AS n FROM jobs GROUP BY queue, status ORDER BY queue, status")
                .query((rs, n) -> new QueueStats.QueueRow(rs.getString("queue"),
                        JobStatus.valueOf(rs.getString("status")), rs.getLong("n")))
                .list();
        for (QueueStats.QueueRow row : rows) {
            byStatus.merge(row.status(), row.count(), Long::sum);
        }

        Map<String, Object> recent = jdbc.sql("""
                        SELECT count(*) FILTER (WHERE outcome = 'SUCCEEDED') AS succeeded,
                               count(*) FILTER (WHERE outcome <> 'SUCCEEDED') AS failed
                        FROM job_attempts WHERE finished_at > now() - interval '60 seconds'
                        """)
                .query().singleRow();
        long succeeded = ((Number) recent.get("succeeded")).longValue();
        long failed = ((Number) recent.get("failed")).longValue();

        Double oldestPending = jdbc.sql("""
                        SELECT EXTRACT(EPOCH FROM now() - min(run_at))::float8
                        FROM jobs WHERE status = 'PENDING' AND run_at <= now()
                        """)
                .query(Double.class).optional().orElse(null);

        List<QueueStats.WorkerInfo> workers = jdbc.sql("""
                        SELECT w.*, (SELECT count(*) FROM jobs j WHERE j.status = 'RUNNING' AND j.locked_by = w.id) AS running
                        FROM workers w ORDER BY w.id
                        """)
                .query((rs, n) -> new QueueStats.WorkerInfo(
                        rs.getString("id"), rs.getString("hostname"), rs.getString("queues"),
                        rs.getInt("concurrency"), instant(rs, "started_at"), instant(rs, "last_heartbeat"),
                        rs.getLong("running")))
                .list();

        return new QueueStats(byStatus, rows, succeeded, failed, succeeded / 60.0, oldestPending, workers);
    }

    /** Counts jobs by status, cheaper than {@link #stats()}; used by tests and benchmarks. */
    public Map<JobStatus, Long> countByStatus() {
        Map<JobStatus, Long> counts = new LinkedHashMap<>();
        for (JobStatus s : JobStatus.values()) {
            counts.put(s, 0L);
        }
        jdbc.sql("SELECT status, count(*) AS n FROM jobs GROUP BY status")
                .query(rs -> {
                    counts.put(JobStatus.valueOf(rs.getString("status")), rs.getLong("n"));
                });
        return counts;
    }

    // ------------------------------------------------------------------ helpers

    private void validate(NewJob job) {
        if (job.type() == null || job.type().isBlank()) {
            throw new IllegalArgumentException("job type is required");
        }
        if (job.maxAttempts() != null && job.maxAttempts() < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
    }

    private static String queueOf(NewJob job) {
        return job.queue() == null || job.queue().isBlank() ? "default" : job.queue();
    }

    private int maxAttemptsOf(NewJob job) {
        return job.maxAttempts() == null ? defaultMaxAttempts : job.maxAttempts();
    }

    private static double delaySecondsOf(NewJob job) {
        return job.delay() == null ? 0.0 : seconds(job.delay());
    }

    private static double seconds(Duration d) {
        return d.toNanos() / 1_000_000_000.0;
    }

    private String toJson(Map<String, Object> payload) {
        return json.writeValueAsString(payload == null ? Map.of() : payload);
    }

    private Job mapJob(ResultSet rs, int rowNum) throws SQLException {
        return new Job(
                rs.getLong("id"),
                rs.getString("queue"),
                rs.getString("type"),
                json.readValue(rs.getString("payload"), MAP_TYPE),
                JobStatus.valueOf(rs.getString("status")),
                rs.getInt("priority"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                instant(rs, "run_at"),
                rs.getString("locked_by"),
                instant(rs, "locked_until"),
                rs.getString("last_error"),
                rs.getString("idempotency_key"),
                instant(rs, "created_at"),
                instant(rs, "updated_at"),
                instant(rs, "started_at"),
                instant(rs, "finished_at"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }
}
