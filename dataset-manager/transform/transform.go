// Package transform converts dataset files between formats. Phase 1
// supports jsonl <-> parquet only; csv and other formats land in later
// PRs as we hit them.
//
// All transforms operate on local file paths — the calling activity is
// responsible for downloading source bytes from blob storage to a
// tempdir, invoking the transform, then uploading the result. The
// streaming-from-S3 alternative is impractical because parquet-go
// needs random-access reads and SeekableWriter for output.
package transform

import "context"

// Transformer is the contract every format-converter implements.
//
// Apply reads srcPath, transforms its contents into TargetFormat, and
// writes the result to dstPath. The source file is never modified;
// dst is created (or truncated if it already exists) by the impl.
//
// Implementations MUST honor ctx cancellation. They MAY require the
// source format to match SourceFormat() — calling code is expected to
// check before invoking.
type Transformer interface {
	SourceFormat() string
	TargetFormat() string
	Apply(ctx context.Context, srcPath, dstPath string) error
}

// ForPair returns a Transformer that converts srcFormat -> dstFormat,
// or nil if no such transformer is registered.
func ForPair(srcFormat, dstFormat string) Transformer {
	for _, t := range registered {
		if t.SourceFormat() == srcFormat && t.TargetFormat() == dstFormat {
			return t
		}
	}
	return nil
}

// SupportedTargets returns the set of target formats reachable from
// srcFormat via a single transform. Used by the CLI to validate
// --to flags and by docs/discoverability.
func SupportedTargets(srcFormat string) []string {
	var out []string
	for _, t := range registered {
		if t.SourceFormat() == srcFormat {
			out = append(out, t.TargetFormat())
		}
	}
	return out
}

// registered holds every transform impl. New impls call register() in
// an init() to expose themselves.
var registered []Transformer

func register(t Transformer) { registered = append(registered, t) }
