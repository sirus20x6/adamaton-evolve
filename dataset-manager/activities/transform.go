package activities

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/transform"
)

// ConvertFilesInput drives the transform pass for one version. The
// caller has already invoked BeginVersion to allocate TargetVersionID
// + TargetVersion; this activity reads source files from blob, runs
// each through the chosen Transformer, and uploads the result under a
// new key.
type ConvertFilesInput struct {
	DatasetID       string
	SourceVersionID uuid.UUID
	TargetVersionID uuid.UUID
	TargetVersion   int
	TargetFormat    string // "parquet" | "jsonl" | ...
}

// ConvertFilesOutput mirrors ImportFilesOutput so callers can pass the
// same shape into FinalizeVersion.
type ConvertFilesOutput struct {
	RowCount  int64
	ByteCount int64
	Format    string
	FileCount int
}

// ConvertFiles runs the format conversion for every file in the source
// version. Strategy:
//  1. List source dataset_files.
//  2. For each: download src bytes to local tempfile, dispatch to the
//     registered Transformer, upload the result under the new version's
//     object-key prefix, and accumulate row/byte counts.
//  3. Commit a single dataset_sources row (kind='derived', ref points
//     at the source version) plus all dataset_files rows in one tx.
//
// Source bytes are never mutated; the source version remains addressable
// independently of any transforms applied on top of it.
//
// Retry safety: same as ImportFiles — the workflow sets
// MaximumAttempts=1 because partial re-runs would collide on
// dataset_files UNIQUE(version_id, file_path).
func (a *Activities) ConvertFiles(ctx context.Context, in ConvertFilesInput) (*ConvertFilesOutput, error) {
	if in.DatasetID == "" || in.SourceVersionID == uuid.Nil || in.TargetVersionID == uuid.Nil ||
		in.TargetVersion <= 0 || in.TargetFormat == "" {
		return nil, errors.New("ConvertFiles: DatasetID + Source/TargetVersionID + TargetVersion + TargetFormat are required")
	}

	// Heartbeat for the lifetime of the activity — see ImportFiles for
	// rationale. Parquet ⇄ jsonl conversions can chew through minutes
	// on a Pi without producing visible progress, which would otherwise
	// trip the workflow's 2-minute HeartbeatTimeout.
	stopHB := withHeartbeats(ctx, 30*time.Second)
	defer stopHB()

	srcFiles, srcFormat, err := a.loadSourceFiles(ctx, in.SourceVersionID)
	if err != nil {
		return nil, err
	}
	if len(srcFiles) == 0 {
		return nil, fmt.Errorf("ConvertFiles: source version %s has no files", in.SourceVersionID)
	}

	tr := transform.ForPair(srcFormat, in.TargetFormat)
	if tr == nil {
		return nil, fmt.Errorf("ConvertFiles: no transformer for %s -> %s (source version format=%q)",
			srcFormat, in.TargetFormat, srcFormat)
	}

	a.Logger.WithFields(logrus.Fields{
		"dataset_id":       in.DatasetID,
		"source_version":   in.SourceVersionID,
		"target_version":   in.TargetVersion,
		"source_format":    srcFormat,
		"target_format":    in.TargetFormat,
		"transformer_pair": fmt.Sprintf("%s->%s", tr.SourceFormat(), tr.TargetFormat()),
	}).Info("transform begin")

	stage, err := os.MkdirTemp("", "transform-*")
	if err != nil {
		return nil, fmt.Errorf("ConvertFiles: mkdtemp: %w", err)
	}
	defer os.RemoveAll(stage)

	uploaded := make([]uploadedFile, 0, len(srcFiles))
	for _, sf := range srcFiles {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		uf, ferr := a.transformOneFile(ctx, in, tr, sf, stage)
		if ferr != nil {
			return nil, ferr
		}
		uploaded = append(uploaded, uf)
	}

	source := importer.Source{
		Kind:       "derived",
		Ref:        fmt.Sprintf("version:%s", in.SourceVersionID),
		CommitHash: in.SourceVersionID.String(),
		RawMetadata: map[string]any{
			"source_version_id": in.SourceVersionID.String(),
			"source_format":     srcFormat,
			"target_format":     in.TargetFormat,
			"transformer":       fmt.Sprintf("%s->%s", tr.SourceFormat(), tr.TargetFormat()),
		},
	}
	if err := a.recordImportResults(ctx, in.TargetVersionID, source, uploaded); err != nil {
		return nil, err
	}

	out := &ConvertFilesOutput{
		FileCount: len(uploaded),
		Format:    pickVersionFormat(uploaded),
	}
	for _, f := range uploaded {
		out.ByteCount += f.ByteSize
		if f.RowCount != nil {
			out.RowCount += *f.RowCount
		}
	}

	a.Logger.WithFields(logrus.Fields{
		"dataset_id":     in.DatasetID,
		"target_version": in.TargetVersion,
		"file_count":     out.FileCount,
		"row_count":      out.RowCount,
		"byte_count":     out.ByteCount,
	}).Info("transform complete")
	return out, nil
}

// sourceFileRow is the slice of dataset_files columns we need to drive
// the transform — primarily the object key (where to read from) and the
// logical file_path (which is used to derive the new key after the
// extension swap).
type sourceFileRow struct {
	ObjectKey string
	FilePath  string
	Format    string
}

// loadSourceFiles fetches the source version's file inventory + the
// version-level format (used to look up the right Transformer).
func (a *Activities) loadSourceFiles(ctx context.Context, sourceVersionID uuid.UUID) ([]sourceFileRow, string, error) {
	var versionFormat string
	if err := a.Store.Pool.QueryRow(ctx, `
        SELECT format FROM evo_datasets.dataset_versions WHERE id = $1
    `, sourceVersionID).Scan(&versionFormat); err != nil {
		return nil, "", fmt.Errorf("read source version: %w", err)
	}
	if versionFormat == "mixed" {
		// Mixed-format source: we can't pick a single transform. Fail
		// fast rather than transforming heterogeneous files into a
		// nonsensical "parquet" version where half the rows came from
		// csv.
		return nil, "", fmt.Errorf("source version %s has format=mixed; per-file transforms are not supported yet", sourceVersionID)
	}

	rows, err := a.Store.Pool.Query(ctx, `
        SELECT object_key, file_path, format FROM evo_datasets.dataset_files
        WHERE version_id = $1 ORDER BY file_path
    `, sourceVersionID)
	if err != nil {
		return nil, "", fmt.Errorf("list source files: %w", err)
	}
	defer rows.Close()

	var out []sourceFileRow
	for rows.Next() {
		var r sourceFileRow
		if err := rows.Scan(&r.ObjectKey, &r.FilePath, &r.Format); err != nil {
			return nil, "", fmt.Errorf("scan source file: %w", err)
		}
		out = append(out, r)
	}
	return out, versionFormat, rows.Err()
}

func (a *Activities) transformOneFile(
	ctx context.Context, in ConvertFilesInput, tr transform.Transformer, sf sourceFileRow, stage string,
) (uploadedFile, error) {
	// 1) Pull source bytes to local tempfile.
	srcLocal := filepath.Join(stage, "src-"+sanitiseSlash(sf.FilePath))
	if err := a.downloadBlobToFile(ctx, sf.ObjectKey, srcLocal); err != nil {
		return uploadedFile{}, fmt.Errorf("download %q: %w", sf.ObjectKey, err)
	}

	// 2) Run the transform into another local tempfile.
	dstFilePath := swapExtension(sf.FilePath, in.TargetFormat)
	dstLocal := filepath.Join(stage, "dst-"+sanitiseSlash(dstFilePath))
	if err := tr.Apply(ctx, srcLocal, dstLocal); err != nil {
		return uploadedFile{}, fmt.Errorf("transform %q: %w", sf.FilePath, err)
	}

	// 3) Upload the result + compute sha256 + jsonl row count (if applicable)
	//    in one streaming pass.
	dstObjectKey := fmt.Sprintf("%s/%d/%s", in.DatasetID, in.TargetVersion, dstFilePath)
	uf, err := a.uploadResultFile(ctx, dstLocal, dstObjectKey, dstFilePath, in.TargetFormat)
	if err != nil {
		return uploadedFile{}, fmt.Errorf("upload %q: %w", dstObjectKey, err)
	}
	return uf, nil
}

func (a *Activities) downloadBlobToFile(ctx context.Context, key, localPath string) error {
	rc, err := a.Blob.Get(ctx, key)
	if err != nil {
		return err
	}
	defer rc.Close()
	f, err := os.Create(localPath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, rc); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (a *Activities) uploadResultFile(
	ctx context.Context, localPath, objectKey, filePath, format string,
) (uploadedFile, error) {
	fi, err := os.Stat(localPath)
	if err != nil {
		return uploadedFile{}, err
	}
	size := fi.Size()

	f, err := os.Open(localPath)
	if err != nil {
		return uploadedFile{}, err
	}
	defer f.Close()

	hasher := sha256.New()
	var rowCounter *jsonlRowCounter
	writers := []io.Writer{hasher}
	if format == "jsonl" {
		rowCounter = newJSONLRowCounter()
		writers = append(writers, rowCounter)
	}
	tee := io.TeeReader(f, io.MultiWriter(writers...))
	if _, err := a.Blob.Put(ctx, objectKey, tee, size); err != nil {
		return uploadedFile{}, err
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
	}
	return uf, nil
}

// swapExtension replaces the trailing extension of path with .targetExt.
// Files without an extension get .targetExt appended.
func swapExtension(path, targetExt string) string {
	ext := filepath.Ext(path)
	base := strings.TrimSuffix(path, ext)
	return base + "." + targetExt
}

// sanitiseSlash flattens path separators into '-' so the resulting
// string is safe to use as a local filename. Used for staging files
// derived from object keys like "ultrachat-dpo/3/data/shard-0.jsonl".
func sanitiseSlash(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "/", "-"), string(os.PathSeparator), "-")
}
