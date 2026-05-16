-- 0010_worker_telemetry.up.sql
-- Adds live host telemetry columns to evo.workers so the Nodes UI can
-- show real CPU / RAM gauges instead of just registration-time capacity.
--
-- Sampled by the heartbeat goroutine in core/workerregistry every 30 s
-- from /proc/stat, /proc/meminfo, and /proc/loadavg. All three columns
-- are nullable: workers on non-Linux hosts (or where the probe failed)
-- write NULL and the UI degrades to a "no data" dash.
--
-- REAL (4-byte float) is enough precision — CPU% and load avg are in
-- single-decimal territory, and RAM-used-GB only ever needs one decimal
-- for the gauge label.

ALTER TABLE evo.workers
    ADD COLUMN IF NOT EXISTS cpu_pct     REAL,
    ADD COLUMN IF NOT EXISTS ram_used_gb REAL,
    ADD COLUMN IF NOT EXISTS load_avg_1m REAL;
