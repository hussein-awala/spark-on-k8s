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

-- Admission fences survive controller and serving replica changes, even
-- after the reclaimed generation is gone. Keep alongside lease tombstones.
CREATE TABLE IF NOT EXISTS gateway_reclaims (
    driver_id text PRIMARY KEY REFERENCES gateway_drivers,
    profile text NOT NULL,
    principal text NOT NULL,
    request_id text NOT NULL,
    reclaimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (principal,request_id)
);
CREATE INDEX IF NOT EXISTS gateway_reclaim_order ON gateway_reclaims (profile,reclaimed_at DESC);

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

-- Private, short-lived observations. They never authorize placement or replay.
-- Record the driver request at creation, since a profile can change during an idle spell.
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS requested_cores integer;
ALTER TABLE gateway_drivers ADD COLUMN IF NOT EXISTS requested_mib bigint;
CREATE TABLE IF NOT EXISTS gateway_demand (
    principal text NOT NULL,
    request_id text NOT NULL,
    submitted_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    busy boolean NOT NULL,
    ready_at timestamptz,
    warm boolean NOT NULL DEFAULT false,
    timed_out boolean NOT NULL DEFAULT false,
    PRIMARY KEY (principal,request_id)
);
CREATE INDEX IF NOT EXISTS gateway_demand_age ON gateway_demand (submitted_at);
CREATE TABLE IF NOT EXISTS gateway_observations (
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    event text NOT NULL,
    idle_since timestamptz,
    cores integer,
    mib bigint
);
CREATE INDEX IF NOT EXISTS gateway_observation_age ON gateway_observations (observed_at);

-- A ready-on-insert grant reuses an existing application. Observe each key once,
-- even when an initially refused submission is retried on another replica.
CREATE OR REPLACE FUNCTION gateway_observe_lease() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        INSERT INTO gateway_demand(principal, request_id, busy, ready_at, warm)
        VALUES (NEW.principal, NEW.request_id, false,
                CASE WHEN NEW.state='ready' THEN clock_timestamp() END, NEW.state='ready')
        ON CONFLICT (principal,request_id) DO UPDATE
            SET ready_at=EXCLUDED.ready_at, warm=EXCLUDED.warm;
    ELSIF OLD.state='starting' AND NEW.state IN ('ready','expired') THEN
        UPDATE gateway_demand
        SET ready_at=CASE WHEN NEW.state='ready' THEN clock_timestamp() END,
            timed_out=(NEW.state='expired')
        WHERE principal=NEW.principal AND request_id=NEW.request_id;
    END IF;
    RETURN NULL;
END;
$$;
CREATE OR REPLACE TRIGGER gateway_observe_lease
AFTER INSERT OR UPDATE OF state ON gateway_leases
FOR EACH ROW EXECUTE FUNCTION gateway_observe_lease();

-- Measure actual idle intervals including early admission and delayed cleanup.
-- Label the observed retirement path, not a guessed application failure.
CREATE OR REPLACE FUNCTION gateway_observe_driver() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='idle' AND NEW.state<>'idle' THEN
        INSERT INTO gateway_observations(event,idle_since,cores,mib)
        VALUES ('idle', OLD.updated_at, OLD.requested_cores, OLD.requested_mib);
    END IF;
    IF NEW.state='deleting' AND OLD.state NOT IN ('deleting','quarantined') THEN
        INSERT INTO gateway_observations(event) VALUES (
            CASE WHEN OLD.state='idle' AND OLD.idle_until<=clock_timestamp() THEN 'idle_expiry'
                 WHEN OLD.state='verifying' THEN 'verification'
                 WHEN OLD.state IN ('creating','pending') THEN 'startup'
                 WHEN OLD.draining OR OLD.state='idle' THEN 'drain'
                 ELSE 'retired' END);
    END IF;
    IF NEW.state='deleting' AND NEW.delete_attempts>OLD.delete_attempts AND NEW.delete_attempts>1 THEN
        INSERT INTO gateway_observations(event) VALUES ('retry');
    ELSIF NEW.state='gone' AND OLD.state='deleting' THEN
        INSERT INTO gateway_observations(event) VALUES ('cleaned');
    END IF;
    RETURN NULL;
END;
$$;
CREATE OR REPLACE TRIGGER gateway_observe_driver
AFTER UPDATE OF state,delete_attempts ON gateway_drivers
FOR EACH ROW EXECUTE FUNCTION gateway_observe_driver();

CREATE OR REPLACE FUNCTION gateway_observe_unconfirmed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO gateway_observations(event) VALUES ('unconfirmed');
    RETURN NULL;
END;
$$;
CREATE OR REPLACE TRIGGER gateway_observe_unconfirmed
AFTER DELETE ON gateway_operations FOR EACH ROW WHEN (NOT OLD.finished)
EXECUTE FUNCTION gateway_observe_unconfirmed();
