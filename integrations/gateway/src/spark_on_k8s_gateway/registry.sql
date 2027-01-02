-- One generation per driver. lease_id identifies the initial or a remaining
-- live member. The complete membership is indexed on gateway_leases below.
-- Rows survive process restarts. Terminal lease and session keys are replay
-- fences and must not be discarded while their namespace is accepted.
CREATE TABLE IF NOT EXISTS gateway_drivers (
    id text PRIMARY KEY,
    principal text NOT NULL,
    profile text NOT NULL,
    revision text NOT NULL,
    state text NOT NULL CHECK (state IN
        ('pending','creating','active','verifying','idle','deleting','quarantined','gone')),
    lease_id text,
    draining boolean NOT NULL DEFAULT false,
    idle_seconds integer NOT NULL,
    idle_until timestamptz,
    claim text,
    claim_until timestamptz,
    receipt jsonb,
    endpoint text,
    app_id text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Keep the namespace used for submission even if the SDK never returned a
-- driver UID. A quarantine resolution authorizes verification, never reuse.
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS namespace_uid text;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS delete_attempts integer NOT NULL DEFAULT 0;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS reconciled_by text;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS reconciled_at timestamptz;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS isolation text NOT NULL DEFAULT 'exclusive'
    CHECK (isolation IN ('exclusive','dedicated','session','user','team'));
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS team text;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS runtime_until timestamptz;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS grant_floor integer NOT NULL DEFAULT 0;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS slot_limit integer;
CREATE INDEX IF NOT EXISTS gateway_capacity ON gateway_drivers (profile, principal, revision, state)
    WHERE state <> 'gone';
CREATE INDEX IF NOT EXISTS gateway_driver_order ON gateway_drivers (updated_at DESC);
CREATE INDEX IF NOT EXISTS gateway_work ON gateway_drivers (updated_at)
    WHERE state NOT IN ('gone','quarantined');

CREATE TABLE IF NOT EXISTS gateway_leases (
    id text PRIMARY KEY,
    principal text NOT NULL,
    profile text NOT NULL,
    request_id text NOT NULL,
    driver_id text NOT NULL REFERENCES gateway_drivers,
    state text NOT NULL CHECK (state IN ('starting','ready','expired','released','failed')),
    implicit boolean NOT NULL,
    slots integer NOT NULL CHECK (slots > 0),
    lease_seconds integer NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    UNIQUE (principal, request_id)
);
-- Admission serializes on the profile and driver row. Only user/team
-- generations may grant another lease, and only after cold startup.
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS shared_driver boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX IF NOT EXISTS gateway_one_private_run ON gateway_leases (driver_id)
    WHERE state IN ('starting','ready') AND NOT shared_driver;
CREATE UNIQUE INDEX IF NOT EXISTS gateway_one_start ON gateway_leases (driver_id)
    WHERE state = 'starting';
CREATE INDEX IF NOT EXISTS gateway_live_members ON gateway_leases (driver_id)
    WHERE state IN ('starting','ready');
DROP INDEX IF EXISTS gateway_exclusive_run;
CREATE INDEX IF NOT EXISTS gateway_lease_driver ON gateway_leases(driver_id);
CREATE INDEX IF NOT EXISTS gateway_lease_expiry ON gateway_leases (expires_at)
    WHERE state IN ('starting','ready');
CREATE INDEX IF NOT EXISTS gateway_lease_order ON gateway_leases (created_at DESC);

CREATE TABLE IF NOT EXISTS gateway_sessions (
    principal text NOT NULL,
    id text NOT NULL,
    lease_id text NOT NULL REFERENCES gateway_leases,
    state text NOT NULL CHECK (state IN ('opening','active','closing','closed','failed')),
    server_id text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (principal, id)
);
CREATE INDEX IF NOT EXISTS gateway_session_slots ON gateway_sessions (lease_id, state);
CREATE INDEX IF NOT EXISTS gateway_active_sessions ON gateway_sessions (state)
    WHERE state IN ('opening','active','closing');
CREATE INDEX IF NOT EXISTS gateway_session_order ON gateway_sessions (created_at DESC);

-- Retain dispatch IDs for a live session. Once the whole session is fenced
-- the session tombstone supersedes every operation tombstone within it.
CREATE TABLE IF NOT EXISTS gateway_operations (
    lease_id text NOT NULL REFERENCES gateway_leases,
    session_id text NOT NULL,
    id text NOT NULL,
    finished boolean NOT NULL DEFAULT false,
    PRIMARY KEY (lease_id, session_id, id)
);
-- Existing rows have no recoverable dispatch attempt and stay fenced.
ALTER TABLE gateway_operations ADD COLUMN IF NOT EXISTS attempt_id text;

-- Keep the physical driver ID after retiring the private receipt. An older
-- release may already have removed it. Never guess an end time from expiry.
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS driver_uid text;
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS ended_at timestamptz;
UPDATE gateway_drivers SET driver_uid = receipt #>> '{server,run,driver_uid}'
    WHERE driver_uid IS NULL AND receipt IS NOT NULL AND state <> 'gone';
CREATE INDEX IF NOT EXISTS gateway_run_sessions ON gateway_sessions (lease_id, id);

-- A named reservation keeps one stable Spark session. A fresh holder UUID
-- fences each attachment. Lost names stay reserved until explicitly ended.
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS named_name text;
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS named_team text;
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS holder_hash text;
ALTER TABLE gateway_leases ADD COLUMN IF NOT EXISTS named_ended boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX IF NOT EXISTS gateway_live_names ON gateway_leases
    (principal, profile, coalesce(named_team,''), named_name)
    WHERE named_name IS NOT NULL AND state <> 'released' AND NOT named_ended;

-- Strict reuse retains only ExecutePlan identifiers through physical deletion.
-- The initial SDK readiness probe has no workload lease.
CREATE TABLE IF NOT EXISTS gateway_handoff_operations (
    driver_id text NOT NULL REFERENCES gateway_drivers,
    principal text NOT NULL,
    session_id text NOT NULL,
    operation_id text NOT NULL,
    lease_id text REFERENCES gateway_leases,
    PRIMARY KEY (driver_id,principal,session_id,operation_id)
);
