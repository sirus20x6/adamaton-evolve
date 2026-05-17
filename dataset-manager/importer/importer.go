// Package importer fetches dataset bytes from upstream sources
// (local directories now; HuggingFace + Kaggle in later PRs) into a
// staging directory the activity layer can then upload to blob storage.
//
// The contract is intentionally narrow: importers know nothing about
// the database, the blob backend, or Temporal. They produce a Fetched
// value describing where the bytes live and how to clean up afterward.
// Everything downstream of that is the activity layer's job.
package importer

import "context"

// Source records the provenance of a dataset version. It maps directly
// onto the evo_datasets.dataset_sources row that an importer's caller
// will write after Fetch returns.
type Source struct {
	Kind        string         // "local" | "huggingface" | "kaggle" | "derived"
	Ref         string         // local path, "owner/repo[@revision]", "owner/slug"
	CommitHash  string         // upstream-specific stable ID (HF sha, Kaggle versionNumber). Empty for local.
	License     string         // upstream-reported license, empty when unknown
	RawMetadata map[string]any // unparsed metadata blob, persisted as JSONB
}

// Fetched is the result of resolving a Source into bytes on local disk.
// LocalDir is the directory containing the files; Files are absolute
// paths inside LocalDir. Cleanup is mandatory — callers MUST defer it
// after they finish uploading, even if Fetch returned an error mid-way
// (a partially-populated Fetched still needs its tempdir reaped). For
// importers that point at an existing on-disk directory (LocalImporter),
// Cleanup is a no-op so the user's source data is not touched.
type Fetched struct {
	Source   Source
	LocalDir string
	Files    []string
	Cleanup  func() error
}

// Importer is the single-method contract every source type implements.
//
// Implementations MUST NOT touch the database, the blob backend, or
// anything outside their staging directory — separation of concerns
// keeps importers trivially testable.
type Importer interface {
	Fetch(ctx context.Context, ref string) (*Fetched, error)
}

// NoopCleanup is a helper for importers whose LocalDir is not theirs
// to delete (e.g. LocalImporter). Returning a stub instead of nil
// keeps callers' `defer fetched.Cleanup()` from panicking.
func NoopCleanup() error { return nil }
