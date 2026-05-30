package activities

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-evolve/evolve/store"
)

// MaintenanceActivities groups the housekeeping activities that keep the evo
// schema from accumulating unbounded rows: PurgeOldJobs trims the dispatch
// ledger and CleanupStaleWorkers retires workers that stopped heartbeating.
// Both run on Temporal Schedules (see workerentry/schedule.go) rather than
// inline in the evolutionary loop.
type MaintenanceActivities struct {
	Store  *store.Store
	Logger *logrus.Logger
}

// PurgeJobsInput configures one retention pass over evo.jobs. RetentionDays
// is the age cutoff (rows in a terminal state whose updated_at is older than
// now()-RetentionDays are deleted). Limit caps how many rows a single call
// removes so a large backlog drains in bounded chunks instead of one giant
// transaction. Both have defaults.
type PurgeJobsInput struct {
	RetentionDays int `json:"retention_days,omitempty"`
	Limit         int `json:"limit,omitempty"`
}

// PurgeJobsOutput. Deleted is how many rows this call removed; Remaining is
// the count of still-purgeable rows after the delete, so the workflow knows
// whether to loop for another batch.
type PurgeJobsOutput struct {
	Deleted   int `json:"deleted"`
	Remaining int `json:"remaining"`
}

// terminalJobStatuses are the evo.jobs.status values a job can rest in once
// it's done. Only rows in one of these are eligible for purge — pending /
// assigned / running rows are live work and never deleted by retention.
var terminalJobStatuses = []string{"succeeded", "failed", "no_workers", "cancelled"}

// PurgeOldJobs deletes completed/failed jobs older than the retention window
// in a single bounded batch. The DELETE targets only terminal-status rows by
// updated_at age; a CTE picks at most Limit ids (ordered oldest-first) so the
// statement is index-friendly and chunk-bounded. Returns the delete count and
// the remaining purgeable backlog.
func (a *MaintenanceActivities) PurgeOldJobs(ctx context.Context, in PurgeJobsInput) (*PurgeJobsOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	retentionDays := in.RetentionDays
	if retentionDays <= 0 {
		retentionDays = 30
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 1000
	}
	cutoff := time.Duration(retentionDays) * 24 * time.Hour

	// make_interval keeps the cutoff server-side and index-sargable on
	// updated_at. The CTE bounds the delete to `limit` oldest rows.
	const del = `
		WITH victims AS (
			SELECT id FROM evo.jobs
			WHERE status = ANY($1)
			  AND updated_at < NOW() - $2::interval
			ORDER BY updated_at
			LIMIT $3
		)
		DELETE FROM evo.jobs j USING victims v WHERE j.id = v.id
	`
	interval := fmt.Sprintf("%d hours", int(cutoff.Hours()))
	tag, err := a.Store.Pool.Exec(ctx, del, terminalJobStatuses, interval, limit)
	if err != nil {
		return nil, fmt.Errorf("PurgeOldJobs: delete: %w", err)
	}
	deleted := int(tag.RowsAffected())

	var remaining int
	const cnt = `
		SELECT count(*) FROM evo.jobs
		WHERE status = ANY($1) AND updated_at < NOW() - $2::interval
	`
	if err := a.Store.Pool.QueryRow(ctx, cnt, terminalJobStatuses, interval).Scan(&remaining); err != nil {
		return nil, fmt.Errorf("PurgeOldJobs: count remaining: %w", err)
	}

	log.WithFields(logrus.Fields{
		"deleted":        deleted,
		"remaining":      remaining,
		"retention_days": retentionDays,
	}).Info("PurgeOldJobs: batch complete")
	return &PurgeJobsOutput{Deleted: deleted, Remaining: remaining}, nil
}

// CleanupWorkersInput configures one stale-worker sweep. StaleAfterMinutes is
// how long a worker may go without a heartbeat before it's marked offline
// (defaults to 5m worth — well past the 30s heartbeat cadence + jitter).
// RemoveAfterDays additionally hard-deletes rows for workers that have been
// offline and silent for that long, so the table doesn't grow with the
// ghosts of one-off workers. RemoveAfterDays<=0 disables deletion (mark-only).
type CleanupWorkersInput struct {
	StaleAfterMinutes int `json:"stale_after_minutes,omitempty"`
	RemoveAfterDays   int `json:"remove_after_days,omitempty"`
}

// CleanupWorkersOutput. MarkedOffline is how many active rows were flipped to
// offline this pass; Removed is how many long-dead rows were deleted.
type CleanupWorkersOutput struct {
	MarkedOffline int `json:"marked_offline"`
	Removed       int `json:"removed"`
}

// CleanupStaleWorkers marks workers offline when their last_heartbeat is
// older than the stale threshold, and (optionally) removes rows that have
// been silent for RemoveAfterDays. Operator-pinned lifecycle states
// (draining / maintenance / banned) are never auto-flipped — only 'active'
// rows go stale → offline, mirroring the upsert's CASE guard in
// core/workerregistry. This is the cleanup counterpart to the heartbeat
// goroutine's normal Close()-time offline write: it catches workers that
// were killed (OOM, SIGKILL, power loss) without a clean shutdown.
func (a *MaintenanceActivities) CleanupStaleWorkers(ctx context.Context, in CleanupWorkersInput) (*CleanupWorkersOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	staleMin := in.StaleAfterMinutes
	if staleMin <= 0 {
		staleMin = 5
	}
	staleInterval := fmt.Sprintf("%d minutes", staleMin)

	const mark = `
		UPDATE evo.workers
		SET status = 'offline', last_seen = NOW()
		WHERE status = 'active'
		  AND last_heartbeat < NOW() - $1::interval
	`
	markTag, err := a.Store.Pool.Exec(ctx, mark, staleInterval)
	if err != nil {
		return nil, fmt.Errorf("CleanupStaleWorkers: mark offline: %w", err)
	}
	marked := int(markTag.RowsAffected())

	removed := 0
	if in.RemoveAfterDays > 0 {
		removeInterval := fmt.Sprintf("%d hours", in.RemoveAfterDays*24)
		// Only delete rows that are already offline AND have been silent
		// past the removal horizon. Live/operator-held states are excluded.
		const rm = `
			DELETE FROM evo.workers
			WHERE status = 'offline'
			  AND last_heartbeat < NOW() - $1::interval
		`
		rmTag, err := a.Store.Pool.Exec(ctx, rm, removeInterval)
		if err != nil {
			return nil, fmt.Errorf("CleanupStaleWorkers: remove dead: %w", err)
		}
		removed = int(rmTag.RowsAffected())
	}

	log.WithFields(logrus.Fields{
		"marked_offline":      marked,
		"removed":             removed,
		"stale_after_minutes": staleMin,
		"remove_after_days":   in.RemoveAfterDays,
	}).Info("CleanupStaleWorkers: sweep complete")
	return &CleanupWorkersOutput{MarkedOffline: marked, Removed: removed}, nil
}

// AnalyzeDistillCandidatesOutput. Analyzed is true once the ANALYZE has run
// (it always does unless the table is missing, which never happens after the
// 0009 migration).
type AnalyzeDistillCandidatesOutput struct {
	Analyzed bool `json:"analyzed"`
}

// AnalyzeDistillCandidates refreshes planner statistics on
// evo.distill_candidates so the partial index from migration 0009
// (distill_candidates_unused_idx, WHERE label='valid_correction' AND
// used_in_run IS NULL) keeps getting used. As the trainer stamps used_in_run
// on consumed rows, the fraction matching that partial predicate shrinks
// fast; if autovacuum's ANALYZE lags, the planner can mis-estimate the
// index's selectivity and revert the dataprep SELECT to a full table scan.
// Running ANALYZE on a Temporal Schedule keeps stats fresh between autovacuum
// passes. ANALYZE is transaction-safe and cheap on this small table; we do
// NOT use VACUUM/REINDEX CONCURRENTLY here (those can't run inside the
// activity's statement boundary the way ANALYZE can, and aren't needed).
func (a *MaintenanceActivities) AnalyzeDistillCandidates(ctx context.Context) (*AnalyzeDistillCandidatesOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	if _, err := a.Store.Pool.Exec(ctx, `ANALYZE evo.distill_candidates`); err != nil {
		return nil, fmt.Errorf("AnalyzeDistillCandidates: analyze: %w", err)
	}
	log.Info("AnalyzeDistillCandidates: stats refreshed")
	return &AnalyzeDistillCandidatesOutput{Analyzed: true}, nil
}
