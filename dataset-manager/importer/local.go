package importer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
)

// LocalImporter resolves a Source by pointing at an existing on-disk
// directory. Useful for testing, for bootstrapping datasets the user
// has already curated locally, and as a regression target for the
// activity layer that doesn't require network access.
type LocalImporter struct{}

// NewLocal constructs a LocalImporter. Returned as a pointer so future
// configuration knobs (recursion limits, file-type filters) can be
// added without changing the call site.
func NewLocal() *LocalImporter { return &LocalImporter{} }

// Fetch validates that ref is an existing directory, walks it
// deterministically, and returns a Fetched whose Cleanup is a no-op
// (the user's directory is not ours to delete).
func (l *LocalImporter) Fetch(ctx context.Context, ref string) (*Fetched, error) {
	abs, err := filepath.Abs(ref)
	if err != nil {
		return nil, fmt.Errorf("local importer: resolve absolute path %q: %w", ref, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("local importer: stat %q: %w", abs, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("local importer: %q is not a directory", abs)
	}

	files, err := walkRegularFiles(ctx, abs)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("local importer: %q contains no regular files", abs)
	}

	return &Fetched{
		Source: Source{
			Kind: "local",
			Ref:  abs,
		},
		LocalDir: abs,
		Files:    files,
		Cleanup:  NoopCleanup,
	}, nil
}

// walkRegularFiles returns every regular file under root, sorted for
// determinism. Symlinks, sockets, and directories are skipped so the
// activity layer's row-count + sha256 loop never blocks on a fifo or
// chases a circular link.
func walkRegularFiles(ctx context.Context, root string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if d.IsDir() {
			return nil
		}
		// d.Type() == 0 means a regular file; anything else (symlink,
		// device, fifo) is intentionally skipped.
		if d.Type() != 0 {
			return nil
		}
		out = append(out, path)
		return nil
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("local importer: walk %q: %w", root, err)
	}
	sort.Strings(out)
	return out, nil
}

// Compile-time assertion that *LocalImporter satisfies Importer.
var _ Importer = (*LocalImporter)(nil)
