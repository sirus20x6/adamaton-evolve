package blob_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/minio"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/blob"
)

const (
	testMinioImage = "minio/minio:RELEASE.2025-04-22T22-12-26Z"
	testAccessKey  = "minioadmin"
	testSecretKey  = "minioadmin"
)

// sharedMinio is started once per test binary run and reused across
// every test that calls newBackend. testcontainers' Ryuk reaper handles
// shutdown on process exit, so no explicit cleanup is registered.
var (
	sharedMinioOnce sync.Once
	sharedMinioErr  error
	sharedEndpoint  string
)

func startSharedMinio() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	container, err := minio.Run(ctx, testMinioImage,
		minio.WithUsername(testAccessKey),
		minio.WithPassword(testSecretKey),
	)
	if err != nil {
		sharedMinioErr = err
		return
	}
	conn, err := container.ConnectionString(ctx)
	if err != nil {
		sharedMinioErr = err
		return
	}
	sharedEndpoint = "http://" + conn
}

// newBackend returns an S3 backend pointed at a fresh bucket on the
// shared MinIO container. Each test gets its own bucket so they can run
// in parallel without stepping on each other's keys.
func newBackend(t *testing.T) *blob.S3 {
	t.Helper()
	sharedMinioOnce.Do(startSharedMinio)
	if sharedMinioErr != nil {
		t.Fatalf("start shared minio: %v", sharedMinioErr)
	}

	// Bucket names must be 3-63 chars, lowercase, no underscores —
	// sanitise the test name to fit.
	bucket := strings.ToLower(strings.ReplaceAll(t.Name(), "_", "-"))
	bucket = strings.ReplaceAll(bucket, "/", "-")
	if len(bucket) > 63 {
		bucket = bucket[:63]
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	b, err := blob.NewS3(ctx, blob.S3Config{
		Endpoint:           sharedEndpoint,
		Region:             "us-east-1",
		Bucket:             bucket,
		AccessKey:          testAccessKey,
		SecretKey:          testSecretKey,
		MultipartThreshold: 1024, // tiny — multipart triggers easily under test
		PartSize:           5 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3: %v", err)
	}
	if err := b.EnsureBucket(ctx); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}
	return b
}

func TestPutGetRoundtrip(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	payload := []byte("hello dataset manager\n")
	ref, err := b.Put(ctx, "smoke.txt", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if ref.Size != int64(len(payload)) {
		t.Errorf("Put: ref.Size = %d, want %d", ref.Size, len(payload))
	}

	rc, err := b.Get(ctx, "smoke.txt")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("Get: roundtrip mismatch\n  got:  %q\n  want: %q", got, payload)
	}
}

func TestPutSwitchesToMultipartOnSize(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// MultipartThreshold is 1024 in the test backend; 4096 bytes
	// forces multipart via Put.
	payload := make([]byte, 4096)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	ref, err := b.Put(ctx, "large.bin", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("Put (multipart path): %v", err)
	}
	if ref.Size != int64(len(payload)) {
		t.Errorf("Put: ref.Size = %d, want %d", ref.Size, len(payload))
	}

	rc, err := b.Get(ctx, "large.bin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("Get: multipart roundtrip mismatch")
	}
}

func TestPutMultipartExplicit(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	payload := []byte("explicit multipart even when small")
	ref, err := b.PutMultipart(ctx, "explicit.txt", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("PutMultipart: %v", err)
	}
	if ref.Size != int64(len(payload)) {
		t.Errorf("PutMultipart: ref.Size = %d, want %d", ref.Size, len(payload))
	}
}

func TestStatListDelete(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	keys := []string{"data/a.jsonl", "data/b.jsonl", "metadata/manifest.json"}
	payload := []byte("x")
	for _, k := range keys {
		if _, err := b.Put(ctx, k, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}

	ref, err := b.Stat(ctx, "data/a.jsonl")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if ref.Size != 1 {
		t.Errorf("Stat: size = %d, want 1", ref.Size)
	}

	dataObjects, err := b.List(ctx, "data/", 0)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(dataObjects) != 2 {
		t.Errorf("List data/: got %d objects, want 2", len(dataObjects))
	}

	if err := b.Delete(ctx, "data/a.jsonl"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := b.Stat(ctx, "data/a.jsonl"); !errors.Is(err, blob.ErrNotFound) {
		t.Errorf("Stat after Delete: got %v, want ErrNotFound", err)
	}

	// Idempotent delete: removing an already-gone key must not error.
	if err := b.Delete(ctx, "data/a.jsonl"); err != nil {
		t.Errorf("Delete idempotency: got %v, want nil", err)
	}
}

func TestGetMissing(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if _, err := b.Get(ctx, "no-such-key"); !errors.Is(err, blob.ErrNotFound) {
		t.Errorf("Get missing: got %v, want ErrNotFound", err)
	}
	if _, err := b.Stat(ctx, "no-such-key"); !errors.Is(err, blob.ErrNotFound) {
		t.Errorf("Stat missing: got %v, want ErrNotFound", err)
	}
}

func TestEnsureBucketIdempotent(t *testing.T) {
	t.Parallel()
	b := newBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// newBackend already called EnsureBucket once — a second call must
	// be a no-op, not a failure.
	if err := b.EnsureBucket(ctx); err != nil {
		t.Errorf("EnsureBucket (second call): %v", err)
	}
}
