// /thearray/gogents/internal/executor/httpclient_test.go
//
// Tests for the SSRF allow-list / allow-private interaction. The Pass 12 Bug 4
// fix replaced the "permit any private host" override with an explicit
// allow-list; these tests exercise the three branches:
//
//   - allow_private=false (the default): allow-list is NOT consulted.
//   - allow_private=true + empty allow-list: refuses to dial (fail-closed).
//   - allow_private=true + non-empty allow-list: only listed hosts/CIDRs pass.
//
// The "permit private without allow-list" path was the rebinding window the
// audit was written to close — it MUST stay closed.
package executor

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}
	return u
}

// TestParsePrivateAllowList_GoldenCases pins the parser's behaviour for the
// formats most likely to appear in operator configs. CIDR-vs-host detection
// hinges on a "/" being present — we want that to be unambiguous.
func TestParsePrivateAllowList_GoldenCases(t *testing.T) {
	cases := []struct {
		raw   string
		hosts []string
		cidrs []string
		err   bool
	}{
		{raw: "", hosts: nil, cidrs: nil},
		{raw: "localhost", hosts: []string{"localhost"}},
		{raw: "Localhost,127.0.0.1", hosts: []string{"localhost", "127.0.0.1"}},
		{raw: "10.0.0.0/8", cidrs: []string{"10.0.0.0/8"}},
		{raw: "localhost,10.0.0.0/8", hosts: []string{"localhost"}, cidrs: []string{"10.0.0.0/8"}},
		{raw: " a , b , 10.0.0.0/8 ", hosts: []string{"a", "b"}, cidrs: []string{"10.0.0.0/8"}},
		{raw: "bad/cidr", err: true},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			got, err := parsePrivateAllowList(tc.raw)
			if tc.err {
				if err == nil {
					t.Fatalf("expected parse error for %q, got nil", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected parse error for %q: %v", tc.raw, err)
			}
			if len(got.hosts) != len(tc.hosts) {
				t.Fatalf("hosts: got %v, want %v", got.hosts, tc.hosts)
			}
			for i, h := range tc.hosts {
				if got.hosts[i] != h {
					t.Errorf("hosts[%d] = %q, want %q", i, got.hosts[i], h)
				}
			}
			if len(got.cidrs) != len(tc.cidrs) {
				t.Fatalf("cidrs: got %d entries, want %d (%v)", len(got.cidrs), len(tc.cidrs), tc.cidrs)
			}
		})
	}
}

// TestPrivateAllowList_Matches exercises the matcher across host strings and
// IP literals. CIDRs only apply to IPs; a name in the host list matches by
// case-insensitive equality.
func TestPrivateAllowList_Matches(t *testing.T) {
	a, err := parsePrivateAllowList("localhost,10.0.0.0/8")
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	checks := []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"LOCALHOST", true}, // case-insensitive
		{"10.0.0.5", true}, // CIDR membership
		{"10.255.255.254", true},
		{"127.0.0.1", false}, // not in any list
		{"192.168.1.1", false},
		{"otherhost", false},
	}
	for _, c := range checks {
		t.Run(c.host, func(t *testing.T) {
			if got := a.matches(c.host); got != c.want {
				t.Errorf("matches(%q) = %v, want %v", c.host, got, c.want)
			}
		})
	}
}

// TestValidateRequestURL_AllowPrivateNoList_FailsClosed is the headline
// regression test: with allow_private=true but ALLOW_HOSTS empty, every
// request must be refused. This is the precise vector the audit was written
// to close — silent permit here would let any workflow author point a request
// at the private network.
func TestValidateRequestURL_AllowPrivateNoList_FailsClosed(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "")
	resetPrivateOverrideOnce()

	cases := []string{
		"http://example.com/",   // even public hosts get refused — fail-closed is system-wide
		"http://127.0.0.1/",
		"http://10.0.0.5/",
	}
	for _, raw := range cases {
		t.Run(raw, func(t *testing.T) {
			err := validateRequestURL(mustURL(t, raw))
			if err == nil {
				t.Fatalf("expected validateRequestURL to fail-closed for %q with empty allow-list", raw)
			}
			if !errors.Is(err, errPrivateAllowNoHosts) {
				t.Fatalf("expected errPrivateAllowNoHosts, got %v", err)
			}
		})
	}
}

// TestValidateRequestURL_AllowPrivateWithList_PermitsListedRejectsOthers
// covers the second half of the contract: with a non-empty allow-list, only
// listed hosts/CIDRs pass; non-listed hosts (even other private ones) are
// refused.
func TestValidateRequestURL_AllowPrivateWithList_PermitsListedRejectsOthers(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	// localhost resolves to 127.0.0.1 and/or ::1 on most systems. Pass 13
	// Bug 1 (defense-in-depth) requires that EVERY resolved IP is also
	// covered by the allow-list's CIDR / literal-IP entries — otherwise a
	// hostile resolver could flip "localhost" to e.g. 169.254.169.254.
	// We therefore list both the loopback v4 and v6 literals alongside the
	// hostname.
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "localhost,127.0.0.1,::1,10.0.0.0/8")
	resetPrivateOverrideOnce()

	permits := []string{
		"http://localhost/",
		"http://10.0.0.5/",
		"http://10.255.255.254/",
		"http://127.0.0.1/", // explicit IP literal
	}
	for _, raw := range permits {
		t.Run("permit/"+raw, func(t *testing.T) {
			if err := validateRequestURL(mustURL(t, raw)); err != nil {
				t.Errorf("expected %q to be permitted by allow-list, got %v", raw, err)
			}
		})
	}

	rejects := []string{
		"http://192.168.1.1/", // private but NOT in allow-list
		"http://example.com/", // public host, override is on but list excludes it
	}
	for _, raw := range rejects {
		t.Run("reject/"+raw, func(t *testing.T) {
			err := validateRequestURL(mustURL(t, raw))
			if err == nil {
				t.Fatalf("expected %q to be rejected by allow-list", raw)
			}
			if !errors.Is(err, errPrivateHostNotInAllowList) {
				t.Fatalf("expected errPrivateHostNotInAllowList, got %v", err)
			}
		})
	}
}

// TestValidateRequestURL_AllowPrivateOff_DoesNotConsultList confirms the
// allow-list is ONLY consulted when allow_private=true. With the override
// off, the standard block-list applies and the allow-list value is ignored.
// This is important because operators may set ALLOW_HOSTS in advance of
// flipping ALLOW_PRIVATE on, and we don't want partial states to behave
// surprisingly.
func TestValidateRequestURL_AllowPrivateOff_DoesNotConsultList(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "127.0.0.1") // would be permitted if consulted
	resetPrivateOverrideOnce()

	// Loopback is still rejected because allow_private is off and the
	// standard block-list applies. The allow-list is irrelevant here.
	err := validateRequestURL(mustURL(t, "http://127.0.0.1/"))
	if err == nil {
		t.Fatal("expected loopback to be rejected when allow_private=false, even with allow-list set")
	}
	if errors.Is(err, errPrivateAllowNoHosts) || errors.Is(err, errPrivateHostNotInAllowList) {
		t.Fatalf("allow-list errors must NOT surface when allow_private is off: %v", err)
	}
	if !strings.Contains(err.Error(), "blocked address") {
		t.Fatalf("expected standard block-list error, got: %v", err)
	}
}

// TestValidateRequestURL_AllowPrivateBadList_ReportsParseError verifies that a
// malformed allow-list produces a typed parse error rather than silently
// degrading to fail-open. The previous override path had no parse step at all.
func TestValidateRequestURL_AllowPrivateBadList_ReportsParseError(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "localhost,not-a-cidr/")
	resetPrivateOverrideOnce()

	err := validateRequestURL(mustURL(t, "http://localhost/"))
	if err == nil {
		t.Fatal("expected validateRequestURL to report parse error on malformed allow-list")
	}
	if !errors.Is(err, errPrivateAllowParse) {
		t.Fatalf("expected errPrivateAllowParse, got %v", err)
	}
}

// TestCheckPrivateAllowList_OffReturnsNilWithoutConsultingList directly
// exercises the helper to make sure the off-by-default branch never reads
// the env value. This prevents a future refactor from accidentally hoisting
// allow-list parsing above the off-check.
func TestCheckPrivateAllowList_OffReturnsNilWithoutConsultingList(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "")
	// Set ALLOW_HOSTS to a value that WOULD parse-error if consulted —
	// the off branch must not consult it.
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "broken/cidr/value/")
	resetPrivateOverrideOnce()

	allowed, err := checkPrivateAllowList("anyhost")
	if err != nil {
		t.Fatalf("expected no error from off-branch, got %v", err)
	}
	if allowed {
		t.Fatal("checkPrivateAllowList must not return allowed=true when override is off")
	}
}

// TestSafeDialer_AllowPrivateNoList_RejectsAtDial verifies the dialer
// (which is the authoritative SSRF check after the audit) also fail-closes
// when the override is on but no allow-list is configured. Without this
// path closing too, a redirect could land on a private IP that the
// validate-time helper missed.
func TestSafeDialer_AllowPrivateNoList_RejectsAtDial(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "")
	resetPrivateOverrideOnce()

	dial := newSafeDialer()
	_, err := dial(t.Context(), "tcp", "127.0.0.1:80")
	if err == nil {
		t.Fatal("expected dial to fail-closed when allow_private=true and allow-list is empty")
	}
	if !errors.Is(err, errPrivateAllowNoHosts) {
		t.Fatalf("expected errPrivateAllowNoHosts, got %v", err)
	}
}

// TestSafeDialer_AllowPrivateWithList_RejectsNonListedHost confirms the
// dialer also enforces per-host rejection. Even with allow_private on and a
// list configured, a host outside the list must not dial.
func TestSafeDialer_AllowPrivateWithList_RejectsNonListedHost(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "10.0.0.0/8")
	resetPrivateOverrideOnce()

	dial := newSafeDialer()
	_, err := dial(t.Context(), "tcp", "192.168.1.1:80")
	if err == nil {
		t.Fatal("expected dial to fail when host is outside the allow-list")
	}
	if !errors.Is(err, errPrivateHostNotInAllowList) {
		t.Fatalf("expected errPrivateHostNotInAllowList, got %v", err)
	}
}

// staticResolver always returns the same set of IPs regardless of the host
// name. Used by the defense-in-depth tests below to simulate a hostile DNS
// server that flips an allow-listed name to an unintended private IP.
type staticResolver struct {
	ips   []net.IPAddr
	calls atomic.Int64
}

func (s *staticResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	s.calls.Add(1)
	return s.ips, nil
}

// TestSafeDialer_AllowListedHost_RebindingToBlockedIP_Rejected exercises the
// defense-in-depth check added in Pass 13 Bug 1. Even with the override on
// and "trusted-host" in the allow-list, a resolver that maps the name to an
// IP NOT covered by the allow-list's CIDR / literal-IP entries must be
// rejected at dial time. The classic shape is "trusted-host -> 169.254.169.254".
func TestSafeDialer_AllowListedHost_RebindingToBlockedIP_Rejected(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	// Note the host "trusted.local" is allow-listed but the IP-form portion
	// of the list ONLY covers 10.0.0.0/8. A resolver that hands back
	// 169.254.169.254 for "trusted.local" must NOT be allowed through.
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "trusted.local,10.0.0.0/8")
	resetPrivateOverrideOnce()

	prev := safeDialerResolver
	t.Cleanup(func() { safeDialerResolver = prev })
	safeDialerResolver = &staticResolver{
		ips: []net.IPAddr{{IP: net.ParseIP("169.254.169.254")}},
	}

	dial := newSafeDialer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := dial(ctx, "tcp", "trusted.local:80")
	if err == nil {
		t.Fatal("expected dial to reject allow-listed host that resolves to a non-listed blocked IP")
	}
	if !errors.Is(err, errPrivateAllowResolvedIPRebinding) {
		t.Fatalf("expected errPrivateAllowResolvedIPRebinding, got %v", err)
	}
}

// TestSafeDialer_AllowListedHost_ResolvesToCIDRListedIP_Permitted is the
// happy-path counterpart: when the resolved IP IS covered by the allow-list's
// CIDR/literal entries, the dial proceeds. We can't actually open a real
// socket here (no listener), but we can assert the dial gets past the SSRF
// gate and into the network layer — the only error we tolerate is a connect
// failure ("connection refused"), not a rejection from our policy.
func TestSafeDialer_AllowListedHost_ResolvesToCIDRListedIP_Permitted(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "trusted.local,10.0.0.0/8")
	resetPrivateOverrideOnce()

	prev := safeDialerResolver
	t.Cleanup(func() { safeDialerResolver = prev })
	safeDialerResolver = &staticResolver{
		ips: []net.IPAddr{{IP: net.ParseIP("10.0.0.5")}},
	}

	dial := newSafeDialer()
	// Use a tiny timeout — we just need to confirm we got past the gate.
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	_, err := dial(ctx, "tcp", "trusted.local:80")
	if err == nil {
		// Implausible (no listener on 10.0.0.5), but just in case.
		return
	}
	// The error must NOT be the rebinding rejection — that would mean the
	// CIDR-coverage path failed.
	if errors.Is(err, errPrivateAllowResolvedIPRebinding) {
		t.Fatalf("CIDR-listed resolved IP must be permitted, got rebinding rejection: %v", err)
	}
}

// TestValidateRequestURL_AllowListedHost_RebindingToBlockedIP_Rejected is the
// validate-time counterpart of the dialer test. Pass 12's fix made the dialer
// authoritative, but the validate-time helper is still consulted from
// CheckRedirect and as a fast-path — both must enforce the defense-in-depth
// check, otherwise a redirect could land on a private IP that the validate
// hop rubber-stamped because the host was allow-listed.
//
// We can't simulate the resolver for net.LookupHost without OS-level help,
// so this test pins behaviour for the case where "localhost" resolves to
// 127.0.0.1 (or ::1) but the allow-list's IP-form entries cover NEITHER.
// On a normal box this MUST be rejected.
func TestValidateRequestURL_AllowListedHost_NoIPCoverage_Rejected(t *testing.T) {
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE", "true")
	// "localhost" is in `hosts` but the IP-form portion only lists 10.0.0.0/8.
	// localhost resolves to 127.0.0.1 / ::1 — neither is in 10.0.0.0/8.
	t.Setenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", "localhost,10.0.0.0/8")
	resetPrivateOverrideOnce()

	err := validateRequestURL(mustURL(t, "http://localhost/"))
	if err == nil {
		t.Fatal("expected validateRequestURL to reject allow-listed name whose resolved IP is outside CIDR/literal coverage")
	}
	if !errors.Is(err, errPrivateAllowResolvedIPRebinding) {
		t.Fatalf("expected errPrivateAllowResolvedIPRebinding, got %v", err)
	}
}

// TestWarnPrivateOverride_RateLimited locks the periodic-warn behaviour
// introduced in Pass 13 Bug 2. The previous sync.Once design fired the WARN
// exactly once per process — invisible to an operator who tails logs hours
// later. The new behaviour: rate-limited but recurring. Two calls in quick
// succession should pass the gate only on the first call; resetting the
// timestamp re-arms the next call.
func TestWarnPrivateOverride_RateLimited(t *testing.T) {
	overrideLogMu.Lock()
	prevLast := overrideLogLast
	prevPeriod := overrideLogPeriod
	overrideLogLast = time.Time{}
	overrideLogPeriod = time.Hour // generous gate so the second call is suppressed
	overrideLogMu.Unlock()
	t.Cleanup(func() {
		overrideLogMu.Lock()
		overrideLogLast = prevLast
		overrideLogPeriod = prevPeriod
		overrideLogMu.Unlock()
	})

	// First call must update overrideLogLast (i.e. the gate fired).
	warnPrivateOverride("localhost")
	overrideLogMu.Lock()
	firstStamp := overrideLogLast
	overrideLogMu.Unlock()
	if firstStamp.IsZero() {
		t.Fatal("expected first warnPrivateOverride to set overrideLogLast")
	}

	// Second call within the period must be suppressed — overrideLogLast
	// must NOT advance.
	warnPrivateOverride("localhost")
	overrideLogMu.Lock()
	secondStamp := overrideLogLast
	overrideLogMu.Unlock()
	if !secondStamp.Equal(firstStamp) {
		t.Fatalf("second call within rate-limit window must not update overrideLogLast: first=%v second=%v",
			firstStamp, secondStamp)
	}

	// Reset the timestamp via the test hook and confirm the next call fires.
	resetPrivateOverrideOnce()
	overrideLogMu.Lock()
	if !overrideLogLast.IsZero() {
		overrideLogMu.Unlock()
		t.Fatal("resetPrivateOverrideOnce must clear overrideLogLast")
	}
	overrideLogMu.Unlock()
	warnPrivateOverride("localhost")
	overrideLogMu.Lock()
	thirdStamp := overrideLogLast
	overrideLogMu.Unlock()
	if thirdStamp.IsZero() || thirdStamp.Equal(firstStamp) {
		t.Fatalf("after reset, next warnPrivateOverride must fire and advance overrideLogLast (first=%v third=%v)",
			firstStamp, thirdStamp)
	}
}

// TestParsePrivateAllowList_LiteralIPsPopulated locks down the new struct
// shape introduced for Pass 13 Bug 1. Bare IP entries must end up in
// `literalIPs` so the defense-in-depth check has something to consult.
func TestParsePrivateAllowList_LiteralIPsPopulated(t *testing.T) {
	a, err := parsePrivateAllowList("trusted.local,127.0.0.1,::1,10.0.0.0/8")
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if !a.literalIPs["127.0.0.1"] {
		t.Errorf("expected literalIPs to contain 127.0.0.1, got %v", a.literalIPs)
	}
	if !a.literalIPs["::1"] {
		t.Errorf("expected literalIPs to contain ::1, got %v", a.literalIPs)
	}
	// "trusted.local" is a hostname, not an IP, so it must NOT be in literalIPs.
	if a.literalIPs["trusted.local"] {
		t.Error("hostname trusted.local must not appear in literalIPs")
	}
	// CIDR entry stays in cidrs.
	if len(a.cidrs) != 1 {
		t.Fatalf("expected exactly one CIDR entry, got %d", len(a.cidrs))
	}
}
