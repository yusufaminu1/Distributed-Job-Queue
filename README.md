# Distributed Job Queue

A job queue backed by PostgreSQL, written in Java 21 / Spring Boot. Stateless worker processes pull jobs from a shared database. The queue provides:

- **At-least-once delivery.** A claimed job is leased, not removed. If the worker dies, the lease expires and the job runs again.
- **Safe concurrent claiming.** Claims use `SELECT … FOR UPDATE SKIP LOCKED`, so two workers never claim the same job and claimers never block each other.
- **Retries with exponential backoff and jitter.** These are configurable per deployment, and `maxAttempts` is set per job.
- **A dead-letter queue.** Jobs that run out of attempts, or that fail with a non-retryable error, are kept for inspection and can be replayed.
- **Visibility.** It includes a live dashboard, a REST API, a per-attempt history for every job, Prometheus metrics and a list of live workers.
- **Fencing.** A worker whose lease expired cannot overwrite the result of the newer attempt.
- **Idempotent enqueue.** An optional `idempotencyKey` means a retried client request creates the job only once.
- **Graceful shutdown, heartbeats, priorities, delayed jobs, multiple queues and retention cleanup.**

## Quick start

**With Docker** (Postgres, 1 API node and 8 worker containers):

```bash
docker compose up --build
# dashboard: http://localhost:8080
scripts/load-test.sh 100000 0.2 5        # 100k jobs, 20% transient failure rate, 5 ms of work each
docker compose up --scale worker=16      # scale workers
```

**Without Docker** (embedded Postgres, data discarded on exit):

```bash
./mvnw spring-boot:test-run -Dspring-boot.run.main-class=dev.jobqueue.LocalDevApplication
# optional: more worker processes, from other terminals
./mvnw -DskipTests package
java -jar target/jobqueue-1.0.0.jar --server.port=0 \
  --spring.datasource.url=jdbc:postgresql://localhost:54320/postgres \
  --spring.datasource.username=postgres --spring.datasource.password=postgres
```

**Tests and benchmark:**

```bash
./mvnw test                  # 29 tests against a real (embedded) PostgreSQL
./mvnw test -Pbenchmark      # 100k jobs, 8 workers, 20% failures; writes target/benchmark-results.md
./mvnw test -Pbenchmark -Dbench.jobs=200000 -Dbench.workers=4 -Dbench.workMs=20   # tune it
```

## Architecture

```
            ┌──────────────┐  POST /api/jobs      ┌─────────────────────────────────────┐
 clients ──▶│   API node   │ ───────────────────▶ │             PostgreSQL              │
            │ (dashboard)  │ ◀─── stats / DLQ ─── │  jobs · job_attempts · workers      │
            └──────────────┘                      └─────────────────────────────────────┘
                                                     ▲   claim (SKIP LOCKED) │ complete / fail
                                                     │   heartbeat, reap      ▼ (fenced)
                                        ┌────────────┴───┐ ┌────────────────┐ ┌────────────────┐
                                        │   worker 1     │ │   worker 2     │ │   worker N     │
                                        │ poller + pool  │ │ poller + pool  │ │ poller + pool  │
                                        └────────────────┘ └────────────────┘ └────────────────┘
```

Workers don't talk to each other, and there is no leader or ZooKeeper. All coordination happens through row locks and leases in Postgres. API and worker nodes run the same jar; `JOBQUEUE_WORKER_ENABLED` picks the role.

### Job lifecycle

```
PENDING ──claim──▶ RUNNING ──success──────────────────────────▶ SUCCEEDED
   ▲                  │
   │                  ├─ failure, attempts < max ──(backoff)──┐
   └──────────────────┤                                       │
   ▲                  ├─ lease expired (worker died) ──reaper─┘
   │                  │
   │                  └─ failure, attempts = max / non-retryable ─▶ DEAD (dead-letter queue)
   └────────────────────────────── replay ──────────────────────────┘
PENDING ──cancel──▶ CANCELLED
```

### How the guarantees work

**Claiming** ([`JobRepository.claim`](src/main/java/dev/jobqueue/core/JobRepository.java)) is one statement:

```sql
WITH next AS (
    SELECT id FROM jobs
    WHERE status = 'PENDING' AND queue = :queue AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT :limit
    FOR UPDATE SKIP LOCKED          -- lock what I pick; skip what others have locked
)
UPDATE jobs j SET status = 'RUNNING', attempts = j.attempts + 1,
                  locked_by = :workerId, locked_until = now() + :lease
FROM next WHERE j.id = next.id
RETURNING j.*;
```

`FOR UPDATE` row-locks the selected jobs until the transaction commits. `SKIP LOCKED` makes a concurrent claimer pass over those rows instead of waiting for them, so 8 workers polling at once each get a disjoint batch. Without `SKIP LOCKED`, they would queue up behind one another on the same rows. A partial index on `(queue, priority, run_at, id) WHERE status = 'PENDING'` keeps this fast however many finished jobs build up.

**At-least-once delivery.** A claim doesn't delete the job. It sets a lease (`locked_until`, 30 s by default), and a running worker renews the leases of its in-flight jobs every 10 s. If the worker crashes, hangs or loses its connection, the lease runs out. A **reaper**, which every worker runs and which is also `SKIP LOCKED` so the work is shared, then moves the job back to `PENDING`. The cost is that a job can run twice: for example, if a worker finishes the work and dies before recording it. Handlers should therefore be idempotent; the job id and the idempotency key exist for this.

**Fencing.** `complete` and `fail` only apply `WHERE locked_by = :me AND attempts = :myAttempt`. Suppose worker A stalls past its lease, the job is reaped, and worker B claims it (attempt 2). When A wakes up, its write matches 0 rows and is discarded, so B's result counts. The `attempts` counter is the fencing token.

**Retries.** When an attempt fails, the job goes back to `PENDING` with `run_at = now() + backoff`, so backoff costs nothing while it waits: the job is just a row the claim query skips. The delay is `min(maxDelay, base · 2^(attempt-1))` with jitter ([`BackoffPolicy`](src/main/java/dev/jobqueue/core/BackoffPolicy.java)):

| Jitter | Delay | Tradeoff |
|---|---|---|
| `NONE` | the ceiling | Predictable, but jobs that failed together (e.g. a downstream outage) all retry together: a thundering herd. |
| `FULL` | random in [0, ceiling] | Spreads retries best (the approach in AWS's "Exponential Backoff and Jitter" article), but a retry can fire almost immediately. |
| `EQUAL` (default) | ceiling/2 + random in [0, ceiling/2] | Spreads retries well and guarantees a minimum wait. |

**Dead-letter queue.** When a job runs out of attempts, or a handler throws `NonRetryableException` (or no handler exists for its type), it goes to `DEAD` and keeps its last error and full attempt history. `POST /api/dead-letter/{id}/replay` (or `/replay` for all) sends it back with extra attempts. Attempt numbers keep counting up, so the history stays unambiguous.

**State and visibility.** Every attempt is recorded in `job_attempts` with the worker, timing, outcome (`SUCCEEDED` / `FAILED` / `LEASE_EXPIRED`) and error. The dashboard and `/api/stats` show counts per status and queue, throughput, failed attempts, queue lag (age of the oldest runnable job) and live workers with their in-flight counts. Micrometer metrics (`jobqueue.jobs.processed{outcome}`, `jobqueue.job.duration{type,outcome}`, `jobqueue.jobs.in_flight`) are served at `/actuator/prometheus`.

## Results

### Benchmark: `./mvnw test -Pbenchmark`

8 workers, each with its own connection pool and 16 threads, drain a backlog of 100,000 jobs. Each job does 5 ms of simulated work and fails transiently 20% of the time, with up to 10 attempts. Postgres runs on the same 16-core Windows 11 desktop.

| Result | Value |
|---|---|
| Enqueue (batch insert via `jsonb_to_recordset`) | 1.8 s, ~54,000 jobs/s |
| Drain time | 20.1 s |
| **Throughput** | **~5,000 jobs/s sustained, 8,700 jobs/s peak** |
| Attempts executed | 125,061 (1.25 per job, as expected from a 20% failure rate) |
| Succeeded / dead-lettered | 100,000 / 0 |
| Same attempt claimed by two workers | 0 |
| Jobs whose handler succeeded more than once | 0 |

### Multi-process test with a crash

An API process and 4 separate worker JVMs shared one Postgres. `scripts/load-test.sh 50000 0.2 5` enqueued 50,000 jobs over HTTP, and one worker process was **hard-killed** (`Stop-Process -Force`) mid-run. The workers held 3,600–4,100 jobs/s and cleared most of the backlog in about 10 s. The killed worker's in-flight job was reaped after its lease expired and completed by another worker. All 50,000 jobs succeeded, with 0 duplicate claims and 0 duplicate successes.

### Why "zero loss at 20% failure" depends on `maxAttempts`

With independent transient failures at rate *p*, a job is dead-lettered only if all of its *n* attempts fail: probability *p*ⁿ.

| max attempts | P(job dead) at p = 0.2 | expected dead per 100k jobs |
|---|---|---|
| 3 | 0.8% | 800 |
| 5 | 0.032% | 32 |
| 10 (default) | 0.0000102% | 0.01 |

The default of 10 attempts is what makes "no jobs lost to transient failures" hold at this failure rate. Fewer attempts would dead-letter a predictable number of jobs, which is the DLQ working as designed.

### Note on the end-to-end tail

Most jobs finish in seconds, but a job that fails 6 or 7 times in a row waits out exponential backoff. With the production defaults (1 s base, 5 min cap) that can take minutes. Benchmark throughput is therefore measured with a shorter backoff (50 ms base, 2 s cap), and `load-test.sh` reports the time to 99% done separately from the time to 100% done.

## Design tradeoffs: why Postgres and not Redis

| | PostgreSQL (this project) | Redis (lists/streams, e.g. Sidekiq, BullMQ) |
|---|---|---|
| **Durability** | WAL plus fsync on commit: an acknowledged enqueue survives a crash. | Durable only as configured (AOF `everysec` can lose about 1 s of writes); replication is async. |
| **Transactional enqueue** | A job can be enqueued **in the same transaction** as the business write (the "outbox" pattern). Either both happen or neither does. | Enqueue is a separate system: crashing between the DB commit and `LPUSH` loses or duplicates the job. |
| **Throughput ceiling** | Thousands to low tens of thousands of jobs/s per primary. Every state change is a row update plus WAL, and generates dead tuples for vacuum. | 100k+ ops/s; everything is in memory. |
| **Querying and visibility** | Plain SQL: "show dead jobs of type X from yesterday" is a `WHERE`, and the attempt history is a join. | Needs secondary structures you maintain yourself, or a separate store. |
| **Ops** | Uses the database you already run. No new infrastructure. | One more stateful system to run, secure, back up and monitor. |
| **Latency** | Polling (100 ms when idle here). `LISTEN/NOTIFY` could make it push-based. | Blocking pops (`BRPOP` / `XREADGROUP`) deliver in about a millisecond. |

**Conclusion:** for most applications, a queue in Postgres is the better default. You get exactly-once *enqueue* with your business data, strong durability and SQL visibility, and you don't add infrastructure. Its ceiling, several thousand jobs/s here on one desktop, is far above what most systems need. Redis (or Kafka/SQS) is the better choice when you need sustained throughput in the tens of thousands per second or more, sub-millisecond pickup latency, or very large fan-out. In those cases you accept weaker durability or lose transactional enqueue.

Other decisions:

- **Leases instead of holding a transaction open while a job runs.** Holding a `FOR UPDATE` lock for the whole job would make crash detection automatic, because the connection drops and the lock is released. But it ties up one DB connection per running job and keeps long transactions open, which blocks vacuum. Leases need only short transactions and let concurrency scale independently of the pool size. The cost is heartbeats and a reaper.
- **Polling instead of `LISTEN/NOTIFY`.** Polling is simple and robust (NOTIFY is lost if nobody is listening and needs a dedicated connection per listener). Workers poll only when they have free slots, claim in batches of up to 32, and sleep only when the queue is empty, so polling costs little under load.
- **DLQ as a status, not a separate table.** Replay is then a single `UPDATE`, and the job keeps its id and history. The partial index ensures dead rows don't slow down claiming.
- **Batch claiming.** One round trip claims up to `min(free slots, 32)` jobs. A worker never claims more than it can start right away, so claimed jobs don't wait while their leases tick down.
- **Retention.** `SUCCEEDED` and `CANCELLED` jobs older than `jobqueue.retention` (7 days) are deleted in batches, so the table and its indexes don't grow forever.

### Known limitations and next steps

- Delivery is at-least-once, not exactly-once. Handlers must be idempotent.
- There is no per-job execution timeout yet: a handler that hangs forever keeps heartbeating its lease. A timeout could cancel the thread and fail the attempt.
- There are no per-queue rate limits or fair scheduling between tenants (queues are round-robined per worker).
- A single Postgres primary is both the ceiling and the single point of failure. Next steps would be partitioning `jobs` by status or time, and running an HA Postgres (Patroni or a managed service).
- `LISTEN/NOTIFY` wakeups would lower pickup latency when the queue is idle.

## API

| Method | Path | |
|---|---|---|
| `POST` | `/api/jobs` | Enqueue `{type, payload, queue?, priority?, maxAttempts?, delaySeconds?, idempotencyKey?}`. Returns 201, or 200 with the existing job if the key was seen before. |
| `POST` | `/api/jobs/batch` | `{jobs: [...]}`, up to 10,000 jobs in one insert |
| `GET` | `/api/jobs?status=&queue=&type=&before=&limit=` | List, newest first (keyset pagination with `before`) |
| `GET` | `/api/jobs/{id}` | Job plus its full attempt history |
| `POST` | `/api/jobs/{id}/cancel` | Cancel a `PENDING` job |
| `GET` | `/api/dead-letter` | Dead-lettered jobs |
| `POST` | `/api/dead-letter/{id}/replay?additionalAttempts=3` | Replay one job |
| `POST` | `/api/dead-letter/replay?queue=` | Replay all dead jobs (optionally of one queue) |
| `GET` | `/api/stats` | Counts, throughput, lag, workers |
| `GET` | `/actuator/prometheus` | Metrics |

Example:

```bash
curl -X POST localhost:8080/api/jobs -H 'Content-Type: application/json' \
  -d '{"type":"simulated","payload":{"durationMs":50,"failureRate":0.5},"maxAttempts":5}'
```

### Writing a handler

```java
@Component
public class SendEmailHandler implements JobHandler {
    public String type() { return "send-email"; }

    public void handle(Job job) throws Exception {
        var to = (String) job.payload().get("to");
        if (to == null) throw new NonRetryableException("missing 'to'");  // straight to the DLQ
        mailer.send(to, ..., /* dedupe key */ "job-" + job.id());         // any other exception: retry with backoff
    }
}
```

## Configuration

All settings live under `jobqueue.*` in [`application.yml`](src/main/resources/application.yml) and can be set by environment variable, e.g. `JOBQUEUE_WORKER_CONCURRENCY=32`.

| Property | Default | |
|---|---|---|
| `worker.enabled` | `true` | Run workers in this process |
| `worker.queues` | `default` | Queues to consume, round-robin |
| `worker.concurrency` | 16 | Parallel jobs per process |
| `worker.batch-size` | 32 | Most jobs claimed per query |
| `worker.lease-duration` | 30s | Visibility timeout |
| `worker.heartbeat-interval` | 10s | Lease renewal interval |
| `worker.reaper-interval` | 5s | How often expired leases are reclaimed |
| `worker.shutdown-grace-period` | 20s | Time in-flight jobs get to finish on shutdown |
| `retry.base-delay` / `retry.max-delay` / `retry.jitter` | 1s / 5m / `EQUAL` | Backoff |
| `default-max-attempts` | 10 | Applies when a job doesn't set it |
| `retention` | 7d | When finished jobs are deleted |

## Project layout

```
src/main/java/dev/jobqueue/
  core/      JobRepository (all SQL / state transitions), BackoffPolicy, Job, NewJob
  worker/    Worker (poller, executor, heartbeat, reaper, shutdown), JobHandler, NonRetryableException
  handlers/  SimulatedWorkHandler (load testing), LogHandler (example)
  api/       REST controllers
  config/    properties and wiring
src/main/resources/db/migration/   Flyway schema
src/main/resources/static/         dashboard
src/test/java/dev/jobqueue/        tests, ThroughputBenchmark, LocalDevApplication
```
