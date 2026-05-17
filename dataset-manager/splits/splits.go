// Package splits builds deterministic train/val/test assignments
// over a dataset_version's rows. Determinism is by
// SHA256(row_ref || "\x00" || salt) -> uint64 -> bucket, so the same
// (version_id, salt) pair always produces the same SplitSet — no need
// to persist the random seed, no drift across replicas.
//
// row_ref is "<file_id>:<row_index>" — stable across reads of the same
// file because JSONL and Parquet both iterate rows in a deterministic
// order. We rely on dataset_files.row_count being populated (true for
// jsonl always, true for parquet once Phase 1 transforms land; absent
// for raw binaries). Files whose row_count is NULL are rejected with
// an explicit error so the caller knows splits can't be built for that
// version.
package splits

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
)

// SplitSet describes one named split-set written into
// evo_datasets.dataset_splits. The companion split_assignments rows
// carry row_ref -> split_name. kfold > 0 marks a fold from a k-fold
// series ("fold-0", "fold-1", ...).
type SplitSet struct {
	ID         uuid.UUID
	VersionID  uuid.UUID
	Name       string
	Salt       string
	Ratios     []float32
	SplitNames []string
	KFold      int
}

// Make assigns each row in versionID to exactly one named bucket
// according to ratios + salt. ratios must sum to 1.0 (within a small
// tolerance) and have the same length as names. The function is
// deterministic: same (versionID, salt) reproduces the same
// assignments, byte-for-byte.
//
// Existing split-set with the same (version_id, name) tuple aborts the
// call — Make does NOT overwrite. Caller must delete the previous set
// or pick a new name.
func Make(
	ctx context.Context,
	st *store.Store,
	versionID uuid.UUID,
	ratios []float32,
	names []string,
	salt, name string,
) (*SplitSet, error) {
	if len(ratios) == 0 || len(ratios) != len(names) {
		return nil, fmt.Errorf("splits.Make: ratios (%d) and names (%d) must be non-empty and same length",
			len(ratios), len(names))
	}
	if err := validateRatios(ratios); err != nil {
		return nil, err
	}
	if salt == "" {
		return nil, errors.New("splits.Make: salt is required (use a dataset-stable seed, e.g. 'seed-1')")
	}
	if name == "" {
		return nil, errors.New("splits.Make: name is required")
	}

	return doMake(ctx, st, versionID, ratios, names, salt, name, 0)
}

// MakeKFold creates k binary split-sets named "<namePrefix>-0" ..
// "<namePrefix>-{k-1}". This is true k-fold cross-validation: every
// row is assigned a fold number once (hash(row_ref || salt) mod k),
// and lands in the 'val' bucket of exactly that fold's split-set and
// the 'train' bucket of every other fold. The union of val sets across
// all k folds is the full dataset; the intersection of any two val sets
// is empty.
func MakeKFold(
	ctx context.Context,
	st *store.Store,
	versionID uuid.UUID,
	k int,
	salt, namePrefix string,
) ([]*SplitSet, error) {
	if k < 2 {
		return nil, fmt.Errorf("splits.MakeKFold: k must be >= 2, got %d", k)
	}
	if salt == "" {
		return nil, errors.New("splits.MakeKFold: salt is required")
	}
	if namePrefix == "" {
		namePrefix = "fold"
	}

	files, err := loadFilesForSplit(ctx, st, versionID)
	if err != nil {
		return nil, err
	}

	out := make([]*SplitSet, 0, k)
	for i := 0; i < k; i++ {
		ratios := []float32{float32(k-1) / float32(k), 1.0 / float32(k)}
		names := []string{"train", "val"}
		ss, err := writeKFoldSplit(ctx, st, versionID, files,
			ratios, names, salt, fmt.Sprintf("%s-%d", namePrefix, i), i, k)
		if err != nil {
			// Best-effort cleanup: rolling back the previous successful
			// inserts would need a wrapping tx, which is awkward across
			// the per-fold writeKFoldSplit boundary. Caller can drop the
			// dataset_splits rows manually if needed.
			return out, fmt.Errorf("splits.MakeKFold fold %d: %w", i, err)
		}
		out = append(out, ss)
	}
	return out, nil
}

// fileForSplit is the per-file info needed to assign rows to buckets.
type fileForSplit struct {
	ID       uuid.UUID
	RowCount int64
}

func loadFilesForSplit(ctx context.Context, st *store.Store, versionID uuid.UUID) ([]fileForSplit, error) {
	rows, err := st.Pool.Query(ctx, `
        SELECT id, row_count FROM evo_datasets.dataset_files
        WHERE version_id = $1 ORDER BY file_path
    `, versionID)
	if err != nil {
		return nil, fmt.Errorf("list files: %w", err)
	}
	defer rows.Close()

	var out []fileForSplit
	for rows.Next() {
		var (
			id uuid.UUID
			rc *int64
		)
		if err := rows.Scan(&id, &rc); err != nil {
			return nil, fmt.Errorf("scan file: %w", err)
		}
		if rc == nil {
			return nil, fmt.Errorf("file %s has row_count=NULL — splits require every file in the version to have a row count (jsonl/parquet do; binary formats do not)", id)
		}
		out = append(out, fileForSplit{ID: id, RowCount: *rc})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no files for version %s", versionID)
	}
	return out, nil
}

func doMake(
	ctx context.Context, st *store.Store, versionID uuid.UUID,
	ratios []float32, names []string, salt, name string, kfold int,
) (*SplitSet, error) {
	files, err := loadFilesForSplit(ctx, st, versionID)
	if err != nil {
		return nil, err
	}
	return writeSplit(ctx, st, versionID, files, ratios, names, salt, name, kfold)
}

func writeSplit(
	ctx context.Context, st *store.Store, versionID uuid.UUID,
	files []fileForSplit,
	ratios []float32, names []string, salt, name string, kfold int,
) (*SplitSet, error) {
	thresholds := cumulativeThresholds(ratios)
	return writeSplitWithAssigner(ctx, st, versionID, files, ratios, names, salt, name, kfold,
		func(rowRef string) string {
			return names[bucketFor(rowRef, salt, thresholds)]
		})
}

// writeKFoldSplit assigns the val/train labels for the foldIdx'th fold
// of a k-fold partition: a row goes to 'val' iff hash(row_ref||salt)
// mod k == foldIdx, otherwise 'train'. The same hash is used across
// every fold so the val sets are disjoint and cover the full dataset.
func writeKFoldSplit(
	ctx context.Context, st *store.Store, versionID uuid.UUID,
	files []fileForSplit,
	ratios []float32, names []string, salt, name string, foldIdx, k int,
) (*SplitSet, error) {
	return writeSplitWithAssigner(ctx, st, versionID, files, ratios, names, salt, name, foldIdx+1,
		func(rowRef string) string {
			if foldOf(rowRef, salt, k) == foldIdx {
				return "val"
			}
			return "train"
		})
}

// writeSplitWithAssigner is the shared write path: it inserts the
// dataset_splits row, then streams (split_id, row_ref, split_name)
// tuples into split_assignments via CopyFrom — assigner decides the
// label for each row_ref.
func writeSplitWithAssigner(
	ctx context.Context, st *store.Store, versionID uuid.UUID,
	files []fileForSplit,
	ratios []float32, names []string, salt, name string, kfold int,
	assigner func(rowRef string) string,
) (*SplitSet, error) {
	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var splitID uuid.UUID
	if err := tx.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_splits
            (version_id, name, salt, ratios, split_names, kfold)
        VALUES ($1, $2, $3, $4::real[], $5::text[], $6)
        RETURNING id
    `, versionID, name, salt, ratios, names, kfold).Scan(&splitID); err != nil {
		return nil, fmt.Errorf("insert dataset_splits: %w", err)
	}

	// Stream rows into split_assignments via CopyFrom. CopyFrom is the
	// only pgx path that scales — per-row INSERT for a 1M-row dataset
	// takes minutes; CopyFrom does it in seconds.
	src := &assignmentSource{
		splitID:  splitID,
		files:    files,
		assigner: assigner,
	}
	if _, err := tx.CopyFrom(ctx,
		pgx.Identifier{"evo_datasets", "split_assignments"},
		[]string{"split_id", "row_ref", "split_name"},
		src,
	); err != nil {
		return nil, fmt.Errorf("copy split_assignments: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return &SplitSet{
		ID:         splitID,
		VersionID:  versionID,
		Name:       name,
		Salt:       salt,
		Ratios:     ratios,
		SplitNames: names,
		KFold:      kfold,
	}, nil
}

// assignmentSource is a pgx.CopyFromSource that yields one row per
// (file_id, row_index) tuple, computing the bucket on the fly via the
// caller-supplied assigner closure.
type assignmentSource struct {
	splitID  uuid.UUID
	files    []fileForSplit
	assigner func(rowRef string) string

	fileIdx int
	rowIdx  int64
	current [3]any
	done    bool
}

func (a *assignmentSource) Next() bool {
	if a.done {
		return false
	}
	// Skip past any zero-row files.
	for a.fileIdx < len(a.files) && a.rowIdx >= a.files[a.fileIdx].RowCount {
		a.fileIdx++
		a.rowIdx = 0
	}
	if a.fileIdx >= len(a.files) {
		a.done = true
		return false
	}
	rowRef := fmt.Sprintf("%s:%d", a.files[a.fileIdx].ID, a.rowIdx)
	a.current = [3]any{a.splitID, rowRef, a.assigner(rowRef)}
	a.rowIdx++
	return true
}

func (a *assignmentSource) Values() ([]any, error) {
	return a.current[:], nil
}

func (a *assignmentSource) Err() error { return nil }

// cumulativeThresholds turns ratios into uint64 cutoffs in
// [0, math.MaxUint64]. The i'th bucket covers
// [thresholds[i-1], thresholds[i]). Computed in float64 to dodge
// float32 rounding drift across many ratios.
func cumulativeThresholds(ratios []float32) []uint64 {
	out := make([]uint64, len(ratios))
	var acc float64
	for i, r := range ratios {
		acc += float64(r)
		out[i] = uint64(acc * float64(math.MaxUint64))
	}
	// Pin the top bucket exactly at MaxUint64 to avoid a tiny tail
	// landing in no bucket from float rounding.
	if len(out) > 0 {
		out[len(out)-1] = math.MaxUint64
	}
	return out
}

func bucketFor(rowRef, salt string, thresholds []uint64) int {
	v := hash64(rowRef, salt)
	for i, t := range thresholds {
		if v < t {
			return i
		}
	}
	return len(thresholds) - 1
}

// foldOf assigns rowRef to a fold in [0, k). Same row_ref + salt always
// lands in the same fold; rows are evenly distributed across folds
// (modulo SHA-256's near-uniform output).
func foldOf(rowRef, salt string, k int) int {
	return int(hash64(rowRef, salt) % uint64(k))
}

// hash64 is the shared hash used by both bucketFor and foldOf so the
// k-fold and ratio-split paths derive from the same domain.
func hash64(rowRef, salt string) uint64 {
	h := sha256.New()
	h.Write([]byte(rowRef))
	h.Write([]byte{0})
	h.Write([]byte(salt))
	sum := h.Sum(nil)
	return binary.BigEndian.Uint64(sum[:8])
}

const ratioTolerance = 1e-3

func validateRatios(ratios []float32) error {
	var sum float64
	for i, r := range ratios {
		if r <= 0 {
			return fmt.Errorf("splits: ratio[%d] = %g, must be > 0", i, r)
		}
		sum += float64(r)
	}
	if math.Abs(sum-1.0) > ratioTolerance {
		return fmt.Errorf("splits: ratios sum to %.6f, want 1.0 ± %g", sum, ratioTolerance)
	}
	return nil
}
