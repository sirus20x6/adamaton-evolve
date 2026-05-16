-- 0008_nano_events.up.sql
-- Phase P (Structured SSE events) plumbing for the nano-research run
-- monitor stream. There is no event TABLE — events are ephemeral, pushed
-- from workflows to the HTTP service via Postgres NOTIFY/LISTEN and
-- forwarded to the SPA as named SSE events. This migration only
-- registers a small helper function so the Go side
-- (nano-research/activities/emit_event.go) and any SQL inspectors agree
-- on the canonical channel name for a given run id.
--
-- Channel naming rule: `nano_events_<run_id_no_dashes>`. Postgres
-- identifier rules forbid hyphens in channel names, so we strip them.
-- Result is 11 + 32 = 43 bytes, comfortably under the 63-byte NAMEDATALEN
-- limit. UUID v4 with no dashes is unambiguous (matches `[0-9a-f]{32}`).
--
-- pg_notify payload limit is 8000 bytes server-side. Workflow authors
-- keep event payloads to state-transition markers (stage id, trace id,
-- counts); the SPA refetches full rows on demand.

CREATE OR REPLACE FUNCTION evo.nano_event_channel(run_id UUID)
RETURNS TEXT
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT 'nano_events_' || replace($1::text, '-', '')
$$;

COMMENT ON FUNCTION evo.nano_event_channel(UUID) IS
    'Canonical NOTIFY/LISTEN channel name for a nano-research run. '
    'Used by activities/emit_event.go (NOTIFY) and routes/events.go (LISTEN).';
