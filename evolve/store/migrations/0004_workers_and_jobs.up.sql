-- 0004_workers_and_jobs.up.sql
-- Adds the distributed-worker registry + dispatch ledger.
--
-- evo.workers: one row per worker process self-registered at startup.
-- Heartbeat goroutine in core/workerregistry/ updates last_heartbeat
-- every 30s. Schema is intentionally rich — most columns are nullable
-- or empty defaults in v1 so the crypto/reputation columns slot in
-- later without a migration rev.
--
-- evo.jobs: durable dispatch ledger. Every POST /api/v1/jobs/submit
-- writes one row; DispatchWorkflow updates it as the job moves
-- pending → assigned → running → succeeded/failed/no_workers. This
-- row becomes the audit record once signed attestations land.

CREATE TABLE evo.workers (
    id              TEXT        PRIMARY KEY,
    identity        TEXT        NOT NULL,
    hostname        TEXT        NOT NULL,
    tailscale_ip    INET,
    declared_queues TEXT[]      NOT NULL DEFAULT '{}',

    -- Hardware (declared, untrusted today; attested later)
    cpu_arch        TEXT,
    cpu_features    TEXT[]      NOT NULL DEFAULT '{}',
    cpu_count       INTEGER,
    ram_gb          INTEGER,
    gpu_model       TEXT,
    gpu_count       INTEGER,
    gpu_vram_gb     INTEGER,
    driver_version  TEXT,

    -- Identity + permissions + reputation (forward-compat; defaults
    -- are v1 stubs that make SelectCandidates work without any
    -- bookkeeping)
    identity_pubkey TEXT,
    permissions     TEXT[]      NOT NULL DEFAULT '{execute}',
    attestation     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    reputation      JSONB       NOT NULL DEFAULT '{}'::jsonb,

    -- Lifecycle
    status          TEXT        NOT NULL DEFAULT 'active',
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    first_seen      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX workers_status_heartbeat_idx ON evo.workers (status, last_heartbeat DESC);
CREATE INDEX workers_declared_queues_idx  ON evo.workers USING GIN (declared_queues);
CREATE INDEX workers_cpu_features_idx     ON evo.workers USING GIN (cpu_features);
CREATE INDEX workers_permissions_idx      ON evo.workers USING GIN (permissions);

CREATE TABLE evo.jobs (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    kind               TEXT        NOT NULL,
    spec               JSONB       NOT NULL,
    requirements       JSONB       NOT NULL DEFAULT '{}'::jsonb,
    batch_size         INTEGER     NOT NULL DEFAULT 1,
    priority           INTEGER     NOT NULL DEFAULT 0,

    status             TEXT        NOT NULL DEFAULT 'pending',
    submitted_by       TEXT,
    assigned_worker    TEXT        REFERENCES evo.workers(id) ON DELETE SET NULL,
    assigned_queue     TEXT,
    assigned_at        TIMESTAMPTZ,

    workflow_id        TEXT,
    workflow_run_id    TEXT,

    -- Crypto forward-compat (null/empty in v1)
    submitted_pubkey   TEXT,
    signed_attestation TEXT,
    settled_at         TIMESTAMPTZ,

    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX jobs_status_idx           ON evo.jobs (status, created_at DESC);
CREATE INDEX jobs_assigned_worker_idx  ON evo.jobs (assigned_worker, status)
    WHERE assigned_worker IS NOT NULL;
CREATE INDEX jobs_requirements_idx     ON evo.jobs USING GIN (requirements);
