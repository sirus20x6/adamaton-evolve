package executor

import (
	"os"
	"testing"
)

// writeFile is a thin wrapper over os.WriteFile so multiple tests in this
// package can share the same scaffold without repeating the mode bits.
func writeFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o644)
}

// allowPrivateForLocalhostTest sets the env vars that turn the executor's
// SSRF guard into "permit any 127.0.0.0/8 destination" mode. Tests that need
// to talk to httptest.Server (which always binds to loopback) call this
// instead of setting the env vars by hand — so a future change to the
// allow-list semantics only needs an edit in one place.
//
// We allow both `localhost` and `127.0.0.0/8` so tests using either form of
// the loopback address pass; production callers should prefer the narrower
// of the two for their own deployments.
//
// IMPORTANT: this is a TEST helper — production code MUST configure
// GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS explicitly. The bug we just closed (Pass
// 12 Bug 4) was that allow_private with no allow-list let DNS rebinding flip
// any host to a private IP at dial time.
func allowPrivateForLocalhostTest(t *testing.T) {
	t.Helper()
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "localhost,127.0.0.1,127.0.0.0/8,[::1]")
	// Re-arm the one-shot startup-warning so each test actually exercises
	// the warn path; otherwise the first test in the package consumes it
	// and later tests get silent passes.
	resetPrivateOverrideOnce()
}
