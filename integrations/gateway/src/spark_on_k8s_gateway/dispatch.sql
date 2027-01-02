-- Batch admission is separate from leases, session dispatch and run history.
CREATE TABLE IF NOT EXISTS scheduler_config (
    singleton boolean PRIMARY KEY CHECK (singleton),
    fingerprint text NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduler_revisions (
    template text NOT NULL,
    revision text NOT NULL,
    fingerprint text NOT NULL,
    PRIMARY KEY (template, revision)
);
CREATE TABLE IF NOT EXISTS scheduler_turns (
    principal text PRIMARY KEY,
    last_turn timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduler_jobs (
    id text PRIMARY KEY,
    principal text NOT NULL,
    profile text NOT NULL,
    request_id text NOT NULL,
    intent text NOT NULL,
    template text NOT NULL,
    revision text NOT NULL,
    cpu_millis bigint NOT NULL CHECK (cpu_millis > 0),
    memory_mib bigint NOT NULL CHECK (memory_mib > 0),
    max_runtime integer NOT NULL CHECK (max_runtime > 0),
    priority integer NOT NULL CHECK (priority BETWEEN 0 AND 9),
    depends_on text[] NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    run_at timestamptz NOT NULL,
    expires_at timestamptz,
    started_at timestamptz,
    ended_at timestamptz,
    state text NOT NULL CHECK (state IN
        ('queued','dispatching','running','cancelling','succeeded','failed','cancelled','blocked','unknown')),
    cancel_requested boolean NOT NULL DEFAULT false,
    delete_confirmed boolean NOT NULL DEFAULT false,
    receipt jsonb,
    claim text,
    due timestamptz,
    reconciled_by text,
    reconciled_at timestamptz,
    UNIQUE (principal,request_id),
    FOREIGN KEY (template,revision) REFERENCES scheduler_revisions
);
CREATE INDEX IF NOT EXISTS scheduler_recent ON scheduler_jobs (principal, profile, created_at DESC);
-- Keep the hot polling and admission paths independent of terminal history.
CREATE INDEX IF NOT EXISTS scheduler_open ON scheduler_jobs (state, due)
    WHERE state IN ('queued','dispatching','running','cancelling');
CREATE INDEX IF NOT EXISTS scheduler_unknown ON scheduler_jobs (ended_at, id)
    WHERE state='unknown' AND reconciled_at IS NULL;

-- Entire bounded series and its occurrences commit in one admission transaction.
CREATE TABLE IF NOT EXISTS scheduler_series (
    principal text NOT NULL,
    request_id text NOT NULL,
    profile text NOT NULL,
    intent text NOT NULL,
    job_ids text[] NOT NULL,
    PRIMARY KEY (principal,request_id)
);
