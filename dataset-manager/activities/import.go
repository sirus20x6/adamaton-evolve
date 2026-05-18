package activities

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
)

// ImportFilesInput drives a single fetch-and-upload pass for one
// version. SourceKind picks the importer (e.g. "local"); SourceRef is
// passed through to the importer (local: directory path; HF: repo).
// DatasetID + VersionID + Version are produced by an upstream
// BeginVersion activity.
type ImportFilesInput struct {
	DatasetID  string
	VersionID  uuid.UUID
	Version    int
	SourceKind string
	SourceRef  string
}

// ImportFilesOutput aggregates totals over every file uploaded. The
// workflow forwards these to FinalizeVersion.
type ImportFilesOutput struct {
	RowCount  int64
	ByteCount int64
	Format    string // unified format across all files, or "mixed"
	FileCount int
}

// ImportFiles is the heavy lifter:
//  1. invokes the configured importer to Fetch bytes onto local disk;
//  2. for each file, streams bytes to blob storage while computing
//     sha256 + jsonl row count in one pass via io.TeeReader;
//  3. inside a single transaction, inserts every dataset_files row
//     plus the dataset_sources row, so partial state is not visible
//     to readers.
//
// Re-entry safety: if the activity is retried, the second attempt sees
// existing files in blob storage (idempotent overwrite — same key, same
// content) and the dataset_files UNIQUE(version_id, file_path) will
// reject the duplicate inserts, surfacing as a Temporal app error that
// indicates the previous attempt already succeeded for this file.
// Re-running the whole activity from scratch is fine; partial re-runs
// are not — the workflow's retry policy uses MaximumAttempts=1 on the
// import step for this reason.
func (a *Activities) ImportFiles(ctx context.Context, in ImportFilesInput) (*ImportFilesOutput, error) {
	if in.DatasetID == "" || in.VersionID == uuid.Nil || in.Version <= 0 {
		return nil, errors.New("ImportFiles: DatasetID + VersionID + Version are required")
	}
	imp, ok := a.Importers[in.SourceKind]
	if !ok || imp == nil {
		return nil, fmt.Errorf("ImportFiles: no importer registered for kind %q", in.SourceKind)
	}

	// Heartbeat every 30s for the lifetime of the activity. The HF
	// importer pre-downloads the whole dataset to a temp dir before the
	// upload loop runs, and that fetch can easily exceed the workflow's
	// 2-minute HeartbeatTimeout for non-trivial datasets (TinyStories is
	// ~2 GB on a Pi5's network).
	stopHB := withHeartbeats(ctx, 30*time.Second)
	defer stopHB()

	a.Logger.WithFields(logrus.Fields{
		"dataset_id":  in.DatasetID,
		"version":     in.Version,
		"source_kind": in.SourceKind,
		"source_ref":  in.SourceRef,
	}).Info("import begin")

	fetched, err := imp.Fetch(ctx, in.SourceRef)
	if err != nil {
		return nil, fmt.Errorf("ImportFiles: fetch %q: %w", in.SourceRef, err)
	}
	defer func() {
		if cerr := fetched.Cleanup(); cerr != nil {
			a.Logger.WithError(cerr).Warn("importer cleanup failed")
		}
	}()

	uploaded, err := a.uploadAndHashFiles(ctx, in, fetched.LocalDir, fetched.Files)
	if err != nil {
		return nil, err
	}

	out := aggregateFiles(uploaded)
	out.Format = pickVersionFormat(uploaded)

	if err := a.recordImportResults(ctx, in.VersionID, fetched.Source, uploaded); err != nil {
		return nil, err
	}

	a.Logger.WithFields(logrus.Fields{
		"dataset_id": in.DatasetID,
		"version":    in.Version,
		"file_count": out.FileCount,
		"row_count":  out.RowCount,
		"byte_count": out.ByteCount,
	}).Info("import complete")

	return out, nil
}

// uploadedFile is the per-file result the activity carries between the
// upload loop and the DB insert step.
type uploadedFile struct {
	ObjectKey string
	FilePath  string
	ByteSize  int64
	SHA256    string
	RowCount  *int64 // nil for binary / un-counted formats
	Format    string
}

// uploadAndHashFiles streams each file to blob storage while teeing
// the bytes through a sha256 hasher and (for jsonl) a newline counter.
func (a *Activities) uploadAndHashFiles(
	ctx context.Context, in ImportFilesInput, localDir string, files []string,
) ([]uploadedFile, error) {
	out := make([]uploadedFile, 0, len(files))
	for _, abs := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(localDir, abs)
		if err != nil {
			return nil, fmt.Errorf("rel %q: %w", abs, err)
		}
		// Object keys are always forward-slash separated, regardless
		// of host filesystem.
		filePath := filepath.ToSlash(rel)
		objectKey := fmt.Sprintf("%s/%d/%s", in.DatasetID, in.Version, filePath)

		stat, err := os.Stat(abs)
		if err != nil {
			return nil, fmt.Errorf("stat %q: %w", abs, err)
		}
		size := stat.Size()

		uf, err := a.uploadOneFile(ctx, abs, objectKey, filePath, size)
		if err != nil {
			return nil, err
		}
		out = append(out, uf)
	}
	return out, nil
}

func (a *Activities) uploadOneFile(
	ctx context.Context, abs, objectKey, filePath string, size int64,
) (uploadedFile, error) {
	f, err := os.Open(abs)
	if err != nil {
		return uploadedFile{}, fmt.Errorf("open %q: %w", abs, err)
	}
	defer f.Close()

	format := formatFromExt(filePath)
	hasher := sha256.New()

	var rowCounter *jsonlRowCounter
	writers := []io.Writer{hasher}
	if format == "jsonl" {
		rowCounter = newJSONLRowCounter()
		writers = append(writers, rowCounter)
	}
	tee := io.TeeReader(f, io.MultiWriter(writers...))

	if _, err := a.Blob.Put(ctx, objectKey, tee, size); err != nil {
		return uploadedFile{}, fmt.Errorf("blob.Put %q: %w", objectKey, err)
	}

	uf := uploadedFile{
		ObjectKey: objectKey,
		FilePath:  filePath,
		ByteSize:  size,
		SHA256:    hex.EncodeToString(hasher.Sum(nil)),
		Format:    format,
	}
	if rowCounter != nil {
		n := rowCounter.Count()
		uf.RowCount = &n
	} else if format == "json" {
		one := int64(1)
		uf.RowCount = &one
	}
	return uf, nil
}

// recordImportResults inserts dataset_files (one row per file) plus
// the dataset_sources row in a single transaction. Either everything
// lands or nothing does — partial state would corrupt the version's
// invariant that dataset_files matches the bytes in blob storage.
func (a *Activities) recordImportResults(
	ctx context.Context, versionID uuid.UUID, src importer.Source, files []uploadedFile,
) error {
	rawJSON, err := json.Marshal(src.RawMetadata)
	if err != nil {
		return fmt.Errorf("marshal raw metadata: %w", err)
	}
	if len(rawJSON) == 0 || string(rawJSON) == "null" {
		rawJSON = []byte("{}")
	}

	return a.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
            INSERT INTO evo_datasets.dataset_sources
                (version_id, kind, ref, commit_hash, license, raw_metadata)
            VALUES ($1, $2, $3, $4, $5, $6::jsonb)
        `, versionID, src.Kind, src.Ref, src.CommitHash, src.License, string(rawJSON)); err != nil {
			return fmt.Errorf("insert dataset_sources: %w", err)
		}
		for _, f := range files {
			if _, err := tx.Exec(ctx, `
                INSERT INTO evo_datasets.dataset_files
                    (version_id, object_key, file_path, byte_size, sha256, row_count, format)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
            `, versionID, f.ObjectKey, f.FilePath, f.ByteSize, f.SHA256, f.RowCount, f.Format); err != nil {
				return fmt.Errorf("insert dataset_files (%q): %w", f.FilePath, err)
			}
		}
		return nil
	})
}

func aggregateFiles(files []uploadedFile) *ImportFilesOutput {
	out := &ImportFilesOutput{FileCount: len(files)}
	for _, f := range files {
		out.ByteCount += f.ByteSize
		if f.RowCount != nil {
			out.RowCount += *f.RowCount
		}
	}
	return out
}

// pickVersionFormat returns the unified format if every file shares it
// (and the format belongs to the dataset_versions.format CHECK list),
// otherwise "mixed". Unrecognised single-format runs are mapped to
// "mixed" defensively since the CHECK constraint would reject them.
func pickVersionFormat(files []uploadedFile) string {
	allowed := map[string]bool{"jsonl": true, "parquet": true, "csv": true}
	set := map[string]struct{}{}
	for _, f := range files {
		set[f.Format] = struct{}{}
	}
	if len(set) == 1 {
		for f := range set {
			if allowed[f] {
				return f
			}
			return "mixed"
		}
	}
	return "mixed"
}

func formatFromExt(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jsonl", ".ndjson":
		return "jsonl"
	case ".json":
		return "json"
	case ".parquet":
		return "parquet"
	case ".csv":
		return "csv"
	default:
		return "raw"
	}
}

// jsonlRowCounter is an io.Writer that counts non-empty JSONL records
// (records terminated by \n). A trailing line without \n is counted
// only if it had any non-whitespace bytes — matches `wc -l` behavior
// for the common case while still counting unterminated final lines.
type jsonlRowCounter struct {
	count    int64
	inRecord bool
	trailing bytes.Buffer
}

func newJSONLRowCounter() *jsonlRowCounter { return &jsonlRowCounter{} }

func (r *jsonlRowCounter) Write(p []byte) (int, error) {
	for _, b := range p {
		switch b {
		case '\n':
			if r.inRecord {
				r.count++
			}
			r.inRecord = false
		case ' ', '\t', '\r':
			// whitespace alone does not start a record
		default:
			r.inRecord = true
		}
	}
	return len(p), nil
}

func (r *jsonlRowCounter) Count() int64 {
	if r.inRecord {
		return r.count + 1
	}
	return r.count
}
