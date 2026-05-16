-- 0010_worker_telemetry.down.sql
-- Reverse of 0010_worker_telemetry.up.sql.

ALTER TABLE evo.workers
    DROP COLUMN IF EXISTS cpu_pct,
    DROP COLUMN IF EXISTS ram_used_gb,
    DROP COLUMN IF EXISTS load_avg_1m;
