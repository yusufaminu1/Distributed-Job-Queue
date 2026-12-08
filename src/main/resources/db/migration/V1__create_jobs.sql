-- Core job table. One row per job; its status column is the state machine:
--
--   PENDING ──claim──▶ RUNNING ──success──▶ SUCCEEDED
--      ▲                  │
--      └──retry (backoff)─┤ failure, attempts < max_attempts
--                         │ lease expired (worker died) -> reaper
--                         └──────────▶ DEAD  (failure, attempts >= max_attempts)
--
--   PENDING ──cancel──▶ CANCELLED
--   DEAD ──replay──▶ PENDING (manual, from the dead-letter queue)
CREATE TABLE jobs (
    id              BIGSERIAL PRIMARY KEY,
    queue           TEXT        NOT NULL DEFAULT 'default',
    type            TEXT        NOT NULL,
    payload         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status          TEXT        NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
    priority        INT         NOT NULL DEFAULT 0,
    attempts        INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 10 CHECK (max_attempts > 0),
    run_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by       TEXT,
    locked_until    TIMESTAMPTZ,
    last_error      TEXT,
    idempotency_key TEXT        UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ
);

-- The claim query only ever looks at PENDING rows, so a partial index keeps the
-- hot index small no matter how many finished jobs pile up in the table.
CREATE INDEX jobs_claimable_idx ON jobs (queue, priority DESC, run_at, id) WHERE status = 'PENDING';

-- Used by the lease reaper to find RUNNING jobs whose worker stopped heartbeating.
CREATE INDEX jobs_running_lease_idx ON jobs (locked_until) WHERE status = 'RUNNING';

-- Dashboard / API listing by status.
CREATE INDEX jobs_status_idx ON jobs (status, id DESC);

-- History of every execution attempt, for visibility and for verifying delivery
-- guarantees (e.g. "was any job executed twice?").
CREATE TABLE job_attempts (
    id          BIGSERIAL PRIMARY KEY,
    job_id      BIGINT      NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt     INT         NOT NULL,
    worker_id   TEXT        NOT NULL,
    outcome     TEXT        NOT NULL CHECK (outcome IN ('SUCCEEDED', 'FAILED', 'LEASE_EXPIRED')),
    error       TEXT,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX job_attempts_job_idx ON job_attempts (job_id, attempt);
CREATE INDEX job_attempts_finished_idx ON job_attempts (finished_at);

-- Registry of live worker processes (each heartbeats here) for the dashboard.
CREATE TABLE workers (
    id             TEXT PRIMARY KEY,
    hostname       TEXT        NOT NULL,
    queues         TEXT        NOT NULL,
    concurrency    INT         NOT NULL,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now()
);
