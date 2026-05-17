// Package blob abstracts the object-storage layer for dataset bytes.
// Phase 1 ships only an S3-compatible (MinIO) backend, but every caller
// goes through the Backend interface so a LocalFS or seaweedfs swap
// would not ripple beyond this package.
package blob

import (
	"context"
	"errors"
	"io"
)

// ObjectRef identifies a stored object and carries its size + (optional)
// content hash. ETag is the backend's opaque identifier — for S3/MinIO
// it is the content's MD5 for non-multipart uploads, or "<md5>-<parts>"
// for multipart. Callers compute their own sha256 separately; ETag is
// only useful for backend-side change detection.
type ObjectRef struct {
	Bucket string
	Key    string
	Size   int64
	ETag   string
}

// ErrNotFound is returned by Get, Stat, and Delete when the object does
// not exist. Delete is idempotent (callers receive ErrNotFound but may
// safely ignore it); Get and Stat require the caller to handle it.
var ErrNotFound = errors.New("blob: object not found")

// Backend is the contract every storage implementation must satisfy.
//
// Implementations MUST be safe for concurrent use from multiple
// goroutines. Methods MUST honor ctx cancellation.
type Backend interface {
	// EnsureBucket creates the configured bucket if it does not already
	// exist. Idempotent — calling on an existing bucket is a no-op.
	EnsureBucket(ctx context.Context) error

	// Put uploads bytes from r under key. When size >= 0 the
	// implementation MAY use a single PUT (Content-Length is known);
	// when size < 0 or exceeds the implementation's multipart threshold,
	// it MUST transparently switch to multipart upload.
	Put(ctx context.Context, key string, r io.Reader, size int64) (ObjectRef, error)

	// PutMultipart forces multipart upload regardless of size. Useful
	// when the caller wants parallel part uploads or when streaming an
	// unknown-length source.
	PutMultipart(ctx context.Context, key string, r io.Reader) (ObjectRef, error)

	// Get returns a reader for the object at key. Caller must Close
	// the returned ReadCloser. Returns ErrNotFound if absent.
	Get(ctx context.Context, key string) (io.ReadCloser, error)

	// Stat returns the object's metadata. Returns ErrNotFound if absent.
	Stat(ctx context.Context, key string) (ObjectRef, error)

	// List returns every object whose key starts with prefix. Iteration
	// is bounded to maxKeys per call; pagination cursors are not
	// exposed because every Phase 1 caller (importer file inventory,
	// EnsureBucket sanity checks) operates on small versioned scopes.
	List(ctx context.Context, prefix string, maxKeys int) ([]ObjectRef, error)

	// Delete removes the object at key. Treated as idempotent — a
	// missing object is NOT an error from this method's perspective
	// (S3 itself does not surface NotFound on DeleteObject).
	Delete(ctx context.Context, key string) error
}
