package executor

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// sharedClient is the HTTP client used by every executor unless one was
// explicitly supplied. It carries the SSRF-aware redirect check so that any
// request — http_executor, agent_executor, n8n_executor — gets the same
// protection without each executor having to remember to install it.
var (
	sharedClientOnce sync.Once
	sharedClient     *http.Client
)

func getSharedClient() *http.Client {
	sharedClientOnce.Do(func() {
		sharedClient = newSafeClient(60 * time.Second)
	})
	return sharedClient
}

// newSafeClient builds an http.Client with sane connection pooling and the
// SSRF redirect guard installed. Callers may use this directly if they want
// a non-shared client (e.g. with a different timeout).
//
// The transport's DialContext re-resolves and re-validates IPs at dial time
// so that DNS rebinding (a resolver that hands back a public IP for the
// validate-time lookup and a private IP for the connect-time lookup) cannot
// route a connection to internal infrastructure. The validateRequestURL
// fast-path remains as a cheap pre-check for obviously-bad URLs.
func newSafeClient(timeout time.Duration) *http.Client {
	transport := &http.Transport{
		MaxIdleConns:        100,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		// Default Go transport settings otherwise.
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		DialContext:     newSafeDialer(),
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			// Re-validate every hop. SSRF mitigations only matter if redirects
			// can't trivially route a public URL into 127.0.0.1.
			if err := validateRequestURL(req.URL); err != nil {
				return fmt.Errorf("redirect to %q rejected: %w", req.URL.String(), err)
			}
			return nil
		},
	}
}

// dialContextFunc is the signature accepted by http.Transport.DialContext.
type dialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// resolverIface is the subset of net.Resolver used by newSafeDialer; it lets
// tests substitute a fake resolver to simulate DNS rebinding.
type resolverIface interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// safeDialerResolver is overridable from tests to simulate DNS rebinding.
// Production code uses net.DefaultResolver.
var safeDialerResolver resolverIface = net.DefaultResolver

// newSafeDialer returns a DialContext function that re-resolves the host at
// dial time, validates each candidate IP against the SSRF block-list, and
// then dials directly via the IP literal so the connection is guaranteed to
// land on the address we just authorised. This closes the validate→connect
// TOCTOU window that pure-LookupHost-based guards leave open against a
// rebinding DNS server.
func newSafeDialer() dialContextFunc {
	base := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}

		// If the operator has explicitly opted in to private addresses,
		// the override is now scoped to an explicit allow-list — empty
		// list fails closed, host-not-in-list rejects. Without the
		// allow-list a rebinding DNS server could still flip resolution
		// after the validate-time hop.
		if allowPrivateAddrs() {
			allowed, err := checkPrivateAllowList(host)
			if err != nil {
				return nil, fmt.Errorf("dial rejected: %w", err)
			}
			if !allowed {
				// Defensive: checkPrivateAllowList returns (false, nil) only
				// when allow_private is off, which we just confirmed is on.
				return nil, fmt.Errorf("dial rejected: %w", errPrivateHostNotInAllowList)
			}
			// DEFENSE IN DEPTH (Bug 1, Pass 12+): host is allow-listed, but
			// the dial-time resolved IP must ALSO be either in the operator's
			// CIDR/literal-IP entries OR not in the standard block-list.
			// Otherwise a rebinding DNS server can map an allow-listed name
			// to e.g. 169.254.169.254 (AWS metadata) and slip past the
			// host-string check. If the address is already an IP literal the
			// operator listed it directly, so we trust it.
			if ip := net.ParseIP(host); ip != nil {
				return base.DialContext(ctx, network, addr)
			}
			raw := allowPrivateHostsRaw()
			list, parseErr := parsePrivateAllowList(raw)
			if parseErr != nil {
				return nil, fmt.Errorf("dial rejected: %w: %v", errPrivateAllowParse, parseErr)
			}
			ips, err := safeDialerResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, fmt.Errorf("resolve %q: %w", host, err)
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IPs for %s", host)
			}
			// Walk resolved IPs. Pick the first one that is either in the
			// operator's IP-form allow-list, or not blocked at all (i.e. a
			// public IP — override is irrelevant). If we find one we'd
			// otherwise have authorised but the operator didn't pin it,
			// reject as rebinding.
			var lastBlocked net.IP
			for _, ipa := range ips {
				if list.ipPermittedByAllowList(ipa.IP) {
					return base.DialContext(ctx, network, net.JoinHostPort(ipa.IP.String(), port))
				}
				if isBlockedIP(ipa.IP) {
					lastBlocked = ipa.IP
					continue
				}
				// Public IP — operator's allow-list doesn't cover it but
				// also doesn't need to; the standard non-override path
				// would have permitted it.
				return base.DialContext(ctx, network, net.JoinHostPort(ipa.IP.String(), port))
			}
			if lastBlocked != nil {
				return nil, fmt.Errorf("%w: host=%q resolved=%s",
					errPrivateAllowResolvedIPRebinding, host, lastBlocked.String())
			}
			return nil, fmt.Errorf("no usable IPs for %s", host)
		}

		// If the host is already an IP literal we can validate it without
		// touching DNS at all. Otherwise resolve the name and pick the
		// first non-blocked address.
		if ip := net.ParseIP(host); ip != nil {
			if isBlockedIP(ip) {
				return nil, fmt.Errorf("refusing to dial blocked address %s", ip.String())
			}
			return base.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		}

		ips, err := safeDialerResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("resolve %q: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("no IPs for %s", host)
		}

		var lastBlocked net.IP
		for _, ip := range ips {
			if isBlockedIP(ip.IP) {
				lastBlocked = ip.IP
				continue
			}
			return base.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
		}
		if lastBlocked != nil {
			return nil, fmt.Errorf("all resolved IPs are blocked (e.g. %s)", lastBlocked.String())
		}
		return nil, fmt.Errorf("no usable IPs for %s", host)
	}
}

// allowPrivateAddrs returns true when the operator has explicitly opted in to
// letting executors talk to private/loopback IP space. Off by default.
func allowPrivateAddrs() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE")))
	return v == "1" || v == "true" || v == "yes"
}

// allowPrivateHostsRaw returns the raw, comma-separated allow-list value.
// Empty string means no entries.
func allowPrivateHostsRaw() string {
	return strings.TrimSpace(os.Getenv("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS"))
}

// privateAllowList is the parsed form of GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS:
//
//   - hosts:      lower-cased explicit hostnames (NOT IP literals).
//   - cidrs:      CIDR blocks an IP must fall inside to be permitted.
//   - literalIPs: explicit IP-form entries (e.g. "10.0.0.5", not "10.0.0.0/8").
//     Used for defense-in-depth: when a hostname in `hosts` resolves, the
//     resolved IP must fall in `cidrs` OR appear in `literalIPs`, otherwise
//     a DNS server can flip an allowlisted name to an unintended private IP.
//
// We parse on every call (rather than caching) so tests can flip the env var
// via t.Setenv without having to clear an internal cache. Production traffic
// rarely re-parses — it's bounded by request volume, not call frequency.
type privateAllowList struct {
	hosts      []string
	cidrs      []*net.IPNet
	literalIPs map[string]bool
}

// parsePrivateAllowList parses the comma-separated env value into a structured
// allow-list. An entry is treated as a CIDR if it contains "/" and is parseable;
// an entry that parses as a bare IP literal goes into `literalIPs`; everything
// else is an exact hostname (lower-cased). Whitespace around entries is trimmed;
// empty entries are dropped.
//
// IP-form entries populate BOTH `literalIPs` AND `hosts` so that the legacy
// host-equality match keeps working for callers that pass an IP literal as
// the request host. The defense-in-depth check in validateRequestURL only
// reads `cidrs` and `literalIPs`.
//
// The "" host is intentionally NOT special-cased — an entry of "" would match
// no real request and is dropped. Wildcard entries ("*", "0.0.0.0/0", etc.)
// are NOT supported on purpose: the whole point of the allow-list is to be
// explicit.
func parsePrivateAllowList(raw string) (*privateAllowList, error) {
	out := &privateAllowList{literalIPs: map[string]bool{}}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, "/") {
			if _, ipnet, err := net.ParseCIDR(entry); err == nil {
				out.cidrs = append(out.cidrs, ipnet)
				continue
			}
			return nil, fmt.Errorf("invalid CIDR %q in GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS", entry)
		}
		// Bare IPs go into literalIPs (for the resolved-IP cross-check) AND
		// into hosts (so request URLs containing the IP literal still match
		// the host-equality path used by checkPrivateAllowList).
		lower := strings.ToLower(entry)
		// net.ParseIP normalises e.g. "[::1]" if a caller drops the brackets
		// — leave bracket-wrapped entries as opaque hostnames.
		if ip := net.ParseIP(lower); ip != nil {
			out.literalIPs[ip.String()] = true
			if v4 := ip.To4(); v4 != nil {
				out.literalIPs[v4.String()] = true
			}
		}
		out.hosts = append(out.hosts, lower)
	}
	return out, nil
}

// matches reports whether the given hostname (no port) is permitted by this
// allow-list. The hostname may be an IP literal or a name; IP literals are
// matched against both the host list (after canonicalisation) and the CIDR
// list. Names are matched only against the host list — CIDRs require an IP.
func (a *privateAllowList) matches(host string) bool {
	host = strings.ToLower(host)
	for _, h := range a.hosts {
		if h == host {
			return true
		}
	}
	if ip := net.ParseIP(host); ip != nil {
		for _, c := range a.cidrs {
			if c.Contains(ip) {
				return true
			}
		}
	}
	return false
}

// ipPermittedByAllowList reports whether the given resolved IP is one the
// operator explicitly listed (CIDR membership or literal-IP equality). This is
// the DEFENSE-IN-DEPTH check that closes the rebinding window inside the
// allow-list: even when the request's host is in `hosts`, EVERY resolved IP
// must clear this check before we trust the connection. A hostile DNS server
// that maps an allow-listed name to an IP outside the operator-listed set
// (e.g. 169.254.169.254) is rejected even though the host string is allowed.
//
// Returns true for any IP in `cidrs` or `literalIPs`. Returns false for IPs
// not explicitly listed — the caller is responsible for deciding whether
// "not listed" means "reject" (when allow_private is on) or "fall through
// to the standard block-list check" (when allow_private is off).
func (a *privateAllowList) ipPermittedByAllowList(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if a.literalIPs[ip.String()] {
		return true
	}
	if v4 := ip.To4(); v4 != nil && a.literalIPs[v4.String()] {
		return true
	}
	for _, c := range a.cidrs {
		if c.Contains(ip) {
			return true
		}
	}
	return false
}

// Periodic-warn state for the allow-private override. The previous design used
// a sync.Once which logged the override exactly once per process — fine for
// startup but invisible to an operator who tails logs after the override has
// been on for hours, or after a SIGHUP-style reconfig. We now rate-limit the
// warning to roughly one print per overrideLogPeriod while the override
// remains active, which keeps the log volume bounded but guarantees the signal
// keeps re-appearing.
var (
	overrideLogMu     sync.Mutex
	overrideLogLast   time.Time
	overrideLogPeriod = 5 * time.Minute
)

// warnPrivateOverride prints the "SSRF private-IP protection disabled" warning
// at most once per overrideLogPeriod. Safe to call from many request paths.
// `raw` is the configured allow-list; we include it so an operator who first
// notices the warning can tell at a glance which hosts the override actually
// permits.
func warnPrivateOverride(raw string) {
	overrideLogMu.Lock()
	defer overrideLogMu.Unlock()
	if !overrideLogLast.IsZero() && time.Since(overrideLogLast) < overrideLogPeriod {
		return
	}
	overrideLogLast = time.Now()
	fmt.Fprintf(os.Stderr,
		"WARN: GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE=true; SSRF private-IP protection disabled. Configured allow-list: %s\n",
		raw)
}

// privateOverrideOnce is retained only as a back-compat shim for the test-only
// reset hook below. The runtime path now goes through warnPrivateOverride.
var privateOverrideOnce sync.Once

// errPrivateAllowNoHosts is returned when GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE
// is set but GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS is empty. We fail closed: the
// "private allowed" mode without an allow-list is exactly the rebinding
// vector the audit was written to close.
//
// Exported as a sentinel so callers can errors.Is against it (e.g. a startup
// path can match this error and refuse to register the HTTP executor).
var errPrivateAllowNoHosts = errors.New(
	"GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE=true requires a non-empty " +
		"GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS allow-list (refusing to start)",
)

// errPrivateAllowParse is returned when the allow-list itself cannot be
// parsed (e.g. an entry with "/" that isn't a valid CIDR).
var errPrivateAllowParse = errors.New("GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS parse error")

// errPrivateHostNotInAllowList is returned when allow_private mode is on, the
// allow-list is non-empty, but the request URL's host is not in it.
var errPrivateHostNotInAllowList = errors.New(
	"private addresses allowed only for explicit allow-list (host not in GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS)",
)

// errPrivateAllowResolvedIPRebinding is returned when a host IS in the
// allow-list but the resolver hands back an IP that is itself blocked AND not
// covered by any operator-listed CIDR or literal-IP entry. This is the
// rebinding signal: the host string was vouched for, but the resolution
// chain pointed somewhere the operator did NOT authorise.
var errPrivateAllowResolvedIPRebinding = errors.New(
	"allow-listed host resolves to a blocked IP not covered by GOGENTS_HTTP_EXECUTOR_ALLOW_HOSTS CIDR/IP entries",
)

// checkPrivateAllowList returns nil if `host` is permitted by the
// allow-private + allow-list policy, or a typed error otherwise. The returned
// error is wrapped with the offending host for diagnostics.
//
// Behavior:
//   - allow_private OFF (the default): returns nil; caller continues with the
//     normal block-list check. The allow-list is NOT consulted.
//   - allow_private ON + allow-list empty: returns errPrivateAllowNoHosts.
//     This fail-closed is critical — without an allow-list, the override
//     opens up the entire private-IP space to a workflow author.
//   - allow_private ON + parse error: returns errPrivateAllowParse wrapped.
//   - allow_private ON + host in allow-list: returns nil. Caller skips the
//     block-list check (the whole point of the override).
//   - allow_private ON + host NOT in allow-list: returns
//     errPrivateHostNotInAllowList. Even though the operator opted in to
//     private addresses, this specific host wasn't listed — refuse to dial.
func checkPrivateAllowList(host string) (allowed bool, err error) {
	if !allowPrivateAddrs() {
		return false, nil
	}
	raw := allowPrivateHostsRaw()
	if raw == "" {
		return false, errPrivateAllowNoHosts
	}
	list, parseErr := parsePrivateAllowList(raw)
	if parseErr != nil {
		return false, fmt.Errorf("%w: %v", errPrivateAllowParse, parseErr)
	}
	// Periodic warning whenever the override is consulted. Rate-limited to
	// once per overrideLogPeriod so an operator who tails logs hours after
	// the override was flipped still sees the signal — sync.Once-per-process
	// (the previous design) lost that visibility entirely.
	warnPrivateOverride(raw)
	if list.matches(host) {
		return true, nil
	}
	return false, fmt.Errorf("%w: host=%q allow-list=%q", errPrivateHostNotInAllowList, host, raw)
}

// resetPrivateOverrideOnce is a test-only hook so unit tests that toggle the
// env var across cases can re-arm both the legacy sync.Once and the new
// periodic-warn timestamp. Production code never calls it.
func resetPrivateOverrideOnce() {
	privateOverrideOnce = sync.Once{}
	overrideLogMu.Lock()
	overrideLogLast = time.Time{}
	overrideLogMu.Unlock()
}

// validateRequestURL enforces the executor scheme allow-list and the
// private-IP block-list (unless overridden by env). It runs both before the
// initial request and from CheckRedirect.
//
// IMPORTANT: this function is NOT the sole SSRF defence — a rebinding DNS
// server can return a public IP here and a private IP at dial time. The
// authoritative check lives in newSafeDialer, which re-resolves and
// re-validates at connection time. validateRequestURL is retained as a fast
// pre-flight so that obvious misconfiguration produces a clear error before
// we burn a connection attempt.
func validateRequestURL(u *url.URL) error {
	if u == nil {
		return fmt.Errorf("nil URL")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("scheme %q not allowed (only http/https)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("URL has empty host")
	}

	if allowPrivateAddrs() {
		// Even with the operator override, every URL must clear the
		// allow-list. Empty list fails closed; non-allow-listed host
		// rejects. This closes the rebinding window opened by the previous
		// "return nil before any check" behaviour.
		allowed, err := checkPrivateAllowList(host)
		if err != nil {
			return err
		}
		if !allowed {
			return fmt.Errorf("URL host %q: %w", host, errPrivateHostNotInAllowList)
		}
		// DEFENSE IN DEPTH (Bug 1, Pass 12+): a host being in the allow-list
		// is necessary but NOT sufficient. A hostile DNS server can resolve
		// an allow-listed name to a private IP the operator did NOT intend
		// (the classic rebinding shape). Resolve the host and verify that
		// EVERY resolved IP is either:
		//   - in the operator's CIDR/literal-IP allow-list (trusted target), OR
		//   - not in the standard block-list (a public IP the override is
		//     irrelevant to — same fate as the non-override path).
		// If a resolved IP IS blocked AND NOT in the operator's CIDR/literal
		// set, the resolution chain is untrusted; reject.
		//
		// Skip the resolve when host is itself an IP literal — the listing
		// itself is the operator's explicit say-so for that exact address.
		if ip := net.ParseIP(host); ip != nil {
			return nil
		}
		raw := allowPrivateHostsRaw()
		list, parseErr := parsePrivateAllowList(raw)
		if parseErr != nil {
			return fmt.Errorf("%w: %v", errPrivateAllowParse, parseErr)
		}
		addrs, err := net.LookupHost(host)
		if err != nil {
			return fmt.Errorf("resolve %q: %w", host, err)
		}
		if len(addrs) == 0 {
			return fmt.Errorf("no addresses resolved for %q", host)
		}
		for _, a := range addrs {
			ip := net.ParseIP(a)
			if ip == nil {
				continue
			}
			if list.ipPermittedByAllowList(ip) {
				continue
			}
			if isBlockedIP(ip) {
				return fmt.Errorf("%w: host=%q resolved=%s",
					errPrivateAllowResolvedIPRebinding, host, ip.String())
			}
			// Public IP not in the allow-list's IP-form entries — fine,
			// the override doesn't tighten public-IP behaviour.
		}
		return nil
	}

	// Resolve and check every IP the host points at. If any one is private,
	// reject — defends against split-horizon DNS where the first answer is
	// public and the second is internal (or vice versa).
	addrs, err := net.LookupHost(host)
	if err != nil {
		return fmt.Errorf("resolve %q: %w", host, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("no addresses resolved for %q", host)
	}
	for _, a := range addrs {
		ip := net.ParseIP(a)
		if ip == nil {
			continue
		}
		if isBlockedIP(ip) {
			return fmt.Errorf("host %q resolves to blocked address %s", host, ip.String())
		}
	}
	return nil
}

// isBlockedIP returns true if the IP is in any of the SSRF-sensitive ranges.
//
// IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) are normalised to their 4-byte
// form before the CIDR comparison. net.IPNet.Contains requires equal byte
// length, so without this the ::ffff:169.254.169.254 metadata-service
// hostname would slip through every IPv4 CIDR check.
//
// In addition to the RFC 4291 ::ffff:0:0/96 v4-mapped prefix that net.IP.To4()
// already normalises, this function detects the RFC 6052 NAT64 well-known
// prefixes 64:ff9b::/96 and 64:ff9b:1::/48. A hostile resolver could otherwise
// hand back something like 64:ff9b::a9fe:a9fe (AWS metadata via NAT64) and
// slip past every IPv4 CIDR — net.IP.To4() does NOT normalise those, so we
// have to extract the trailing 32 bits ourselves and re-run the block check
// against the synthesised v4 address.
func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	} else if v4 := nat64MappedV4(ip); v4 != nil {
		// RFC 6052 NAT64 mapping. Re-check the embedded v4 against every rule
		// (including the IsLoopback / IsLinkLocal helpers, which only know
		// about v4 once we hand them a 4-byte slice).
		if isBlockedIP(v4) {
			return true
		}
	}
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	for _, cidr := range blockedCIDRs {
		if cidr.Contains(ip) {
			return true
		}
	}
	return false
}

// nat64WellKnown is the RFC 6052 well-known NAT64 prefix 64:ff9b::/96. Any
// address inside this /96 embeds an IPv4 address in its trailing 32 bits.
var nat64WellKnown = mustParseSingleCIDR("64:ff9b::/96")

// nat64WellKnownLocal is the RFC 8215 local-use NAT64 prefix 64:ff9b:1::/48.
// The trailing 32 bits of any address in here also embed an IPv4 address
// (the RFC actually defines a more complex layout for /32-/56, but for
// /48 the v4 lives in the last 32 bits, which is what virtually every
// deployed translator uses).
var nat64WellKnownLocal = mustParseSingleCIDR("64:ff9b:1::/48")

// nat64MappedV4 returns the embedded IPv4 address if ip is a 16-byte v6
// address inside 64:ff9b::/96 or 64:ff9b:1::/48 (RFC 6052 / RFC 8215). It
// returns nil otherwise. Callers are expected to have already tried To4()
// for the standard ::ffff:0:0/96 mapping before falling back here.
func nat64MappedV4(ip net.IP) net.IP {
	v6 := ip.To16()
	if v6 == nil || len(v6) != 16 {
		return nil
	}
	if !nat64WellKnown.Contains(v6) && !nat64WellKnownLocal.Contains(v6) {
		return nil
	}
	// Trailing 32 bits.
	return net.IPv4(v6[12], v6[13], v6[14], v6[15]).To4()
}

func mustParseSingleCIDR(c string) *net.IPNet {
	_, n, err := net.ParseCIDR(c)
	if err != nil {
		panic(fmt.Sprintf("invalid CIDR %q: %v", c, err))
	}
	return n
}

var blockedCIDRs = mustParseCIDRs(
	"10.0.0.0/8",
	"172.16.0.0/12",
	"192.168.0.0/16",
	"127.0.0.0/8",
	"169.254.0.0/16",
	"100.64.0.0/10", // CGNAT
	// RFC 5735 "this network" — net.IP.IsUnspecified only matches the exact
	// 0.0.0.0 sentinel, but the whole 0.0.0.0/8 prefix is reserved and a
	// hostile resolver could synthesise something like 64:ff9b::1 (decoding
	// to 0.0.0.1) to slip past that check.
	"0.0.0.0/8",
	// RFC 1112 reserved (former class E) plus 255.255.255.255 limited
	// broadcast — also bypassable via NAT64 (e.g. 64:ff9b::ffff:ffff
	// decoding to 255.255.255.255). Covers 240.0.0.0–255.255.255.255.
	"240.0.0.0/4",
	"::1/128",
	"fc00::/7",
	"fe80::/10",
)

func mustParseCIDRs(cidrs ...string) []*net.IPNet {
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			panic(fmt.Sprintf("invalid CIDR %q in executor block list: %v", c, err))
		}
		out = append(out, n)
	}
	return out
}
