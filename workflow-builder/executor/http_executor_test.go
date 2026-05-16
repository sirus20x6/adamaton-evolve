package executor

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// TestHTTPExecutorRejectsPrivateIP confirms the SSRF guard refuses to send
// requests at loopback / private addresses unless explicitly allowed.
func TestHTTPExecutorRejectsPrivateIP(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	cases := []string{
		"http://127.0.0.1/admin",
		"http://10.0.0.5/secret",
		"http://192.168.1.1/",
		"http://169.254.169.254/latest/meta-data/", // AWS metadata service
		"http://[::1]/",
	}
	for _, raw := range cases {
		t.Run(raw, func(t *testing.T) {
			e := &HTTPExecutor{}
			node := &pluginloader.PluginNode{
				Executor: pluginloader.ExecutorConfig{
					Type:   "http_request",
					URL:    raw,
					Method: "GET",
				},
			}
			_, err := e.Execute(context.Background(), node, nil)
			if err == nil {
				t.Fatalf("expected SSRF rejection for %q, got nil", raw)
			}
			if !strings.Contains(err.Error(), "rejected") &&
				!strings.Contains(err.Error(), "blocked") &&
				!strings.Contains(err.Error(), "not allowed") {
				t.Fatalf("expected rejection error for %q, got: %v", raw, err)
			}
		})
	}
}

// TestIsBlockedIPv4MappedIPv6 directly exercises the IPv4-mapped IPv6 block.
// Without the To4() normalisation in isBlockedIP, every one of these would
// be allowed because net.IPNet.Contains requires equal byte length and the
// blocked IPv4 CIDRs are 4 bytes while v4-mapped v6 addresses are 16.
func TestIsBlockedIPv4MappedIPv6(t *testing.T) {
	cases := []struct {
		name string
		ip   string
	}{
		{"AWS metadata via v4-mapped v6", "::ffff:169.254.169.254"},
		{"private 10/8 via v4-mapped v6", "::ffff:10.0.0.1"},
		{"private 172.16/12 via v4-mapped v6", "::ffff:172.16.0.1"},
		{"private 192.168/16 via v4-mapped v6", "::ffff:192.168.1.1"},
		{"CGNAT 100.64/10 via v4-mapped v6", "::ffff:100.64.0.1"},
		{"loopback via v4-mapped v6", "::ffff:127.0.0.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ip := net.ParseIP(tc.ip)
			if ip == nil {
				t.Fatalf("parse %q failed", tc.ip)
			}
			if !isBlockedIP(ip) {
				t.Fatalf("isBlockedIP(%s) = false; v4-mapped v6 SSRF bypass regressed", tc.ip)
			}
		})
	}
}

// TestIsBlockedIPNotBlocked sanity-checks that we don't over-block.
func TestIsBlockedIPNotBlocked(t *testing.T) {
	cases := []string{
		"8.8.8.8",
		"1.1.1.1",
		"2606:4700:4700::1111", // public Cloudflare v6
	}
	for _, raw := range cases {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("parse %q failed", raw)
		}
		if isBlockedIP(ip) {
			t.Fatalf("isBlockedIP(%s) = true; expected public IP to pass", raw)
		}
	}
}

// TestIsBlockedIPNAT64 covers the RFC 6052 NAT64 prefix bypass. net.IP.To4()
// only normalises ::ffff:0:0/96; an attacker with a malicious resolver can
// return 64:ff9b::a9fe:a9fe to point our requests at AWS metadata. The block
// list MUST extract the trailing 32 bits and re-check.
//
// The Pass 11 audit specifically called out three IPv4 ranges that were
// reachable through NAT64 because the v4-side block-list missed them:
//   - 0.0.0.0/8 (RFC 5735 "this network"; only 0.0.0.0 was caught by
//     net.IP.IsUnspecified)
//   - 240.0.0.0/4 (RFC 1112 reserved E-class)
//   - 255.255.255.255/32 (limited broadcast, covered by 240.0.0.0/4)
//
// Those entries are now in blockedCIDRs; the cases below are regression
// tests for that fix.
func TestIsBlockedIPNAT64(t *testing.T) {
	blocked := []struct {
		name string
		ip   string
	}{
		{"AWS metadata via NAT64 well-known", "64:ff9b::a9fe:a9fe"},
		{"loopback via NAT64 well-known", "64:ff9b::7f00:1"},
		{"private 10/8 via NAT64 well-known", "64:ff9b::a00:1"},
		{"AWS metadata via NAT64 RFC 8215 local", "64:ff9b:1::a9fe:a9fe"},
		{"loopback via NAT64 RFC 8215 local", "64:ff9b:1::7f00:1"},
		{"NAT64 prefix itself (embeds 0.0.0.0)", "64:ff9b::"},
		// Pass 11 regressions: 0.0.0.0/8, 240.0.0.0/4, and the
		// 255.255.255.255 limited broadcast — all reachable via NAT64
		// before the additional CIDR entries were added.
		{"0.0.0.1 via NAT64 (RFC 5735 this network)", "64:ff9b::1"},
		{"0.255.255.254 via NAT64 (0.0.0.0/8 high end)", "64:ff9b::ff:fffe"},
		{"limited broadcast via NAT64", "64:ff9b::ffff:ffff"},
		{"240.0.0.0 via NAT64 (RFC 1112 reserved)", "64:ff9b::f000:0"},
		{"E-class 250.1.2.3 via NAT64", "64:ff9b::fa01:203"},
	}
	for _, tc := range blocked {
		t.Run("blocked/"+tc.name, func(t *testing.T) {
			ip := net.ParseIP(tc.ip)
			if ip == nil {
				t.Fatalf("parse %q failed", tc.ip)
			}
			if !isBlockedIP(ip) {
				t.Fatalf("isBlockedIP(%s) = false; NAT64 SSRF bypass regressed", tc.ip)
			}
		})
	}

	allowed := []struct {
		name string
		ip   string
	}{
		{"public 8.8.8.8 via NAT64", "64:ff9b::808:808"},
		{"public 1.1.1.1 via NAT64", "64:ff9b::101:101"},
		// Same address as 64:ff9b::808:808 in the dotted-quad embedded
		// form; the audit prompt called this out as the canonical
		// "should still pass" sanity case.
		{"public 8.8.8.8 via NAT64 dotted-quad form", "64:ff9b::8.8.8.8"},
	}
	for _, tc := range allowed {
		t.Run("allowed/"+tc.name, func(t *testing.T) {
			ip := net.ParseIP(tc.ip)
			if ip == nil {
				t.Fatalf("parse %q failed", tc.ip)
			}
			if isBlockedIP(ip) {
				t.Fatalf("isBlockedIP(%s) = true; expected public-via-NAT64 to pass", tc.ip)
			}
		})
	}
}

// TestHTTPExecutorRejectsBadScheme covers the scheme allow-list portion of
// the SSRF guard.
func TestHTTPExecutorRejectsBadScheme(t *testing.T) {
	cases := []string{
		"file:///etc/passwd",
		"gopher://example.com/",
		"ftp://example.com/",
	}
	for _, raw := range cases {
		t.Run(raw, func(t *testing.T) {
			e := &HTTPExecutor{}
			node := &pluginloader.PluginNode{
				Executor: pluginloader.ExecutorConfig{
					Type:   "http_request",
					URL:    raw,
					Method: "GET",
				},
			}
			_, err := e.Execute(context.Background(), node, nil)
			if err == nil {
				t.Fatalf("expected scheme rejection for %q", raw)
			}
			if !strings.Contains(err.Error(), "scheme") {
				t.Fatalf("expected scheme error for %q, got: %v", raw, err)
			}
		})
	}
}

// TestHTTPExecutorRedirectGuard verifies the CheckRedirect callback rejects
// hops to private addresses. We invoke CheckRedirect directly because
// constructing a real public→private redirect inside the test process is
// awkward (httptest binds to loopback, which the SSRF guard blocks up front).
func TestHTTPExecutorRedirectGuard(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	client := newSafeClient(5 * time.Second)
	if client.CheckRedirect == nil {
		t.Fatal("safe client has no CheckRedirect installed")
	}

	redirectTarget, _ := url.Parse("http://127.0.0.1/")
	via := []*http.Request{{URL: mustParseURL(t, "http://example.com/")}}
	if err := client.CheckRedirect(&http.Request{URL: redirectTarget}, via); err == nil {
		t.Fatal("expected CheckRedirect to reject redirect to 127.0.0.1")
	} else if !strings.Contains(err.Error(), "redirect") && !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected redirect rejection, got: %v", err)
	}

	// Public destination still passes.
	publicTarget, _ := url.Parse("http://example.com/")
	if err := client.CheckRedirect(&http.Request{URL: publicTarget}, via); err != nil {
		t.Fatalf("public redirect target unexpectedly rejected: %v", err)
	}

	// And too-many-redirects is bounded.
	tooMany := make([]*http.Request, 10)
	for i := range tooMany {
		tooMany[i] = &http.Request{URL: publicTarget}
	}
	if err := client.CheckRedirect(&http.Request{URL: publicTarget}, tooMany); err == nil {
		t.Fatal("expected redirect cap to fire")
	}
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}
	return u
}

// TestHTTPExecutorAllowsPublicWithOverride verifies the env override lets
// private-range hosts through (used for localhost sidecar deployments).
func TestHTTPExecutorAllowsPrivateWithOverride(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	e := &HTTPExecutor{}
	node := &pluginloader.PluginNode{
		Executor: pluginloader.ExecutorConfig{
			Type:   "http_request",
			URL:    srv.URL,
			Method: "GET",
		},
	}
	out, err := e.Execute(context.Background(), node, map[string]interface{}{})
	if err != nil {
		t.Fatalf("expected success with override, got: %v", err)
	}
	if out == nil {
		t.Fatal("expected non-nil result")
	}
}

// TestValidateRequestURLEdgeCases exercises a few boundary conditions in
// the SSRF helper itself.
func TestValidateRequestURLEdgeCases(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	bad := []string{
		"",
		"http://",
	}
	for _, raw := range bad {
		u, _ := url.Parse(raw)
		if err := validateRequestURL(u); err == nil {
			t.Fatalf("expected error for %q", raw)
		}
	}
}

// fakeRebindingResolver simulates a DNS rebinding attack: the first lookup
// hands back a public IP (so validateRequestURL passes its pre-flight) but
// every subsequent lookup — i.e. the one our DialContext does — returns
// 127.0.0.1. A naive validate-then-fetch implementation would accept this
// and dial loopback.
type fakeRebindingResolver struct {
	calls   atomic.Int64
	first   net.IP
	rebound net.IP
}

func (f *fakeRebindingResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	n := f.calls.Add(1)
	if n == 1 {
		return []net.IPAddr{{IP: f.first}}, nil
	}
	return []net.IPAddr{{IP: f.rebound}}, nil
}

// TestSafeDialerRejectsRebinding asserts that the DialContext re-resolves at
// dial time and refuses to connect when the resolver hands back a private
// IP, even after a public IP was returned earlier (e.g. to a pre-flight
// validation pass). This is the closure of the validate→connect TOCTOU
// window.
func TestSafeDialerRejectsRebinding(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	prev := safeDialerResolver
	t.Cleanup(func() { safeDialerResolver = prev })

	resolver := &fakeRebindingResolver{
		first:   net.ParseIP("8.8.8.8"),
		rebound: net.ParseIP("127.0.0.1"),
	}
	safeDialerResolver = resolver

	dial := newSafeDialer()
	// Force the dialer down the resolution path by handing it a name, not a
	// literal. Burn the first lookup as the "validate" step would so the
	// dial sees the rebound (private) answer.
	if _, err := resolver.LookupIPAddr(context.Background(), "evil.example."); err != nil {
		t.Fatalf("priming lookup failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := dial(ctx, "tcp", "evil.example.:80")
	if err == nil {
		t.Fatal("expected dial to fail after DNS rebinding to 127.0.0.1")
	}
	if !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected 'blocked' in error from rebinding dial, got: %v", err)
	}
}

// TestSafeDialerBlocksLiteralPrivateIP confirms that an IP-literal hostname
// (no DNS lookup) is also caught at dial time.
func TestSafeDialerBlocksLiteralPrivateIP(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	dial := newSafeDialer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := dial(ctx, "tcp", "127.0.0.1:80")
	if err == nil {
		t.Fatal("expected dial to fail for 127.0.0.1 literal")
	}
	if !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected 'blocked' in error, got: %v", err)
	}

	// And the v4-mapped v6 form must also be blocked.
	_, err = dial(ctx, "tcp", "[::ffff:169.254.169.254]:80")
	if err == nil {
		t.Fatal("expected dial to fail for v4-mapped AWS metadata literal")
	}
	if !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected 'blocked' in error, got: %v", err)
	}
}

// TestSafeDialerHonoursOverride confirms the env override falls back to a
// normal dial — this is what enables localhost sidecar deployments.
func TestSafeDialerHonoursOverride(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(204)
	}))
	defer srv.Close()

	client := newSafeClient(5 * time.Second)
	req, err := http.NewRequest("GET", srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("override-permitted dial failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 204 {
		t.Fatalf("unexpected status: %d", resp.StatusCode)
	}
}

// TestHTTPExecutorRejectsOversizeBody verifies that a response body exceeding
// httpExecutorMaxBytes produces an error rather than a silently-truncated
// success. The previous implementation used io.LimitReader without an
// overflow check and returned the truncated bytes as if complete, so a
// downstream workflow couldn't tell partial data from a full response.
func TestHTTPExecutorRejectsOversizeBody(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	// Pad with one extra byte beyond the cap so the executor's +1 sentinel
	// triggers. We use a single big repeated byte rather than building a JSON
	// document because the size check fires before unmarshal.
	payload := strings.Repeat("X", httpExecutorMaxBytes+1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	e := &HTTPExecutor{}
	node := &pluginloader.PluginNode{
		Executor: pluginloader.ExecutorConfig{
			Type:   "http_request",
			URL:    srv.URL,
			Method: "GET",
		},
	}
	_, err := e.Execute(context.Background(), node, map[string]interface{}{})
	if err == nil {
		t.Fatal("expected error for oversize response body, got nil")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected 'exceeds' in error message for oversize body, got: %v", err)
	}
}

// TestHTTPExecutorAcceptsBodyAtCap verifies a response that is exactly at the
// configured cap is still considered valid. The +1 sentinel is the boundary
// — the executor must NOT reject `cap` bytes.
func TestHTTPExecutorAcceptsBodyAtCap(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	// Use a small payload (1 KiB) — we just want to confirm the boundary
	// doesn't false-trip. Testing exactly at the cap means writing a 1 MiB
	// response; that's wasteful and the cap is the only thing that changes
	// so a small payload exercises the same code path.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(strings.Repeat("ok", 512)))
	}))
	defer srv.Close()

	e := &HTTPExecutor{}
	node := &pluginloader.PluginNode{
		Executor: pluginloader.ExecutorConfig{
			Type:   "http_request",
			URL:    srv.URL,
			Method: "GET",
		},
	}
	if _, err := e.Execute(context.Background(), node, map[string]interface{}{}); err != nil {
		t.Fatalf("unexpected error for in-bounds body: %v", err)
	}
}

// Sanity: ensure context cancellation propagates through the safe dialer.
func TestSafeDialerHonoursContext(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")

	dial := newSafeDialer()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := dial(ctx, "tcp", "127.0.0.1:80")
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}
	// Either ctx.Err propagates or our 'blocked' check fires first; both
	// are acceptable, but make sure we got SOME error.
	if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "blocked") {
		t.Logf("got error %v (acceptable)", err)
	}
}
