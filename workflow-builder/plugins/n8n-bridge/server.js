// n8n Bridge Server — loads n8n community node packages and exposes
// their descriptions and execute() methods via HTTP.
//
// SSRF coverage (READ THIS BEFORE TRUSTING IT):
//   The safeFetch() guard below ONLY covers calls made through
//   ctx.helpers.httpRequest / httpRequestWithAuthentication. n8n nodes
//   loaded into this process can `import('node:http')`, call global `fetch`,
//   spawn a child process, or use any other I/O API — none of those go
//   through safeFetch and none are firewalled here. If the threat model
//   includes untrusted node packages, run this bridge in a separate process
//   or container with egress firewall rules (e.g. iptables OUTPUT chain
//   blocking RFC1918 + 169.254.0.0/16 + ::ffff:0:0/96) — that is the only
//   defence that survives a hostile node. The N8N_ALLOWED_PACKAGES allow-list
//   limits which packages we load but does NOT sandbox what they do once
//   loaded.
//
// Other guarantees:
//   - Only packages listed in N8N_ALLOWED_PACKAGES (comma-separated) can be loaded.
//   - When binding to a non-loopback HOST, N8N_BRIDGE_TOKEN is required and must
//     be presented via the `Authorization: Bearer <token>` or `X-API-Key` header
//     on every request except GET /health.
//   - helpers.httpRequest's SSRF guard refuses non-http(s) URLs, refuses
//     IPv6-bracketed hostnames once stripped, pre-resolves the hostname via
//     DNS, refuses the request if any returned address is in a private /
//     loopback / link-local / unique-local / IPv4-mapped-private range, and
//     pins the connect() to the validated IP literal (via a custom Agent
//     lookup) so a rebinding resolver cannot return a private IP at connect
//     time. Set N8N_BRIDGE_ALLOW_PRIVATE_IPS=true to bypass (off by default).
//   - /execute is bounded by N8N_BRIDGE_EXECUTE_TIMEOUT_MS (default 60000ms)
//     and the underlying server enforces requestTimeout/headersTimeout so a
//     stuck node cannot hold a connection forever.
//   - express.json() body parser is capped at 1MB.
//
// Configuration env vars:
//   N8N_BRIDGE_PORT                  (default 5679)
//   N8N_BRIDGE_HOST                  (default 127.0.0.1)
//   N8N_BRIDGE_TOKEN                 (required when host is 0.0.0.0 / ::)
//   N8N_ALLOWED_PACKAGES             (CSV of allow-listed package names)
//   N8N_BRIDGE_EXECUTE_TIMEOUT_MS    (default 60000)
//   N8N_BRIDGE_ALLOW_PRIVATE_IPS     (default false; "true" disables SSRF check)
import express from 'express'
import { existsSync, readdirSync } from 'fs'
import { join, dirname } from 'path'
import { fileURLToPath } from 'url'
import { createRequire } from 'module'
import { promises as dnsPromises } from 'dns'
import net from 'net'
import http from 'http'
import https from 'https'

const require = createRequire(import.meta.url)
const app = express()
app.use(express.json({ limit: '1mb' }))

const PORT = process.env.N8N_BRIDGE_PORT || 5679
const HOST = process.env.N8N_BRIDGE_HOST || '127.0.0.1'
const TOKEN = process.env.N8N_BRIDGE_TOKEN || ''
const EXECUTE_TIMEOUT_MS = Number.parseInt(process.env.N8N_BRIDGE_EXECUTE_TIMEOUT_MS || '60000', 10)
// Per-upstream-request timeout (applied to socket inactivity) and response
// body size cap. Both protect the bridge from a hostile or stuck upstream
// holding a connection or streaming an unbounded body.
const UPSTREAM_TIMEOUT_MS = Number.parseInt(process.env.N8N_BRIDGE_UPSTREAM_TIMEOUT_MS || '60000', 10)
const UPSTREAM_MAX_BODY_BYTES = 16 * 1024 * 1024
const allowedPackages = new Set(
  (process.env.N8N_ALLOWED_PACKAGES || '')
    .split(',')
    .map(name => name.trim())
    .filter(Boolean),
)
const loadedNodes = new Map() // name -> { description, NodeClass, instance, packageName }

if ((HOST === '0.0.0.0' || HOST === '::') && !TOKEN) {
  throw new Error('N8N_BRIDGE_TOKEN is required when binding the bridge to a public address')
}

app.use((req, res, next) => {
  if (!TOKEN || req.path === '/health') {
    next()
    return
  }

  const auth = req.get('authorization') || ''
  const headerToken = req.get('x-api-key') || ''
  const bearerToken = auth.toLowerCase().startsWith('bearer ') ? auth.slice(7).trim() : ''
  if (headerToken !== TOKEN && bearerToken !== TOKEN) {
    res.status(401).json({ error: 'unauthorized' })
    return
  }

  next()
})

// --- SSRF protection helpers --------------------------------------------------

// nat64MappedV4 returns the embedded IPv4 dotted-quad string if `ip` is an
// IPv6 address inside the RFC 6052 well-known NAT64 prefix 64:ff9b::/96 or
// the RFC 8215 local-use prefix 64:ff9b:1::/48 (which keeps the v4 in the
// trailing 32 bits at the /48 length used by every translator we've seen).
// Returns null otherwise. Without this check, a malicious resolver can hand
// back 64:ff9b::a9fe:a9fe and route us at AWS metadata — net.isIP only
// validates syntax, not semantics, and our regex-based v6 rules below don't
// notice the embedded private v4.
function nat64MappedV4(ip) {
  const lower = String(ip).toLowerCase().split('%')[0]
  if (!lower.startsWith('64:ff9b:')) return null
  // Expand `::` so we have a definite count of hextets to slice from.
  const expanded = expandIPv6(lower)
  if (!expanded) return null
  const hextets = expanded.split(':')
  if (hextets.length !== 8) return null
  // 64:ff9b::/96 means hextets[0..5] are 0064:ff9b:0:0:0:0
  // 64:ff9b:1::/48 means hextets[0..2] are 0064:ff9b:0001 (rest don't have
  // to be zero — the v4 still lives in the last two hextets per current
  // translator deployments).
  const isWellKnown =
    hextets[0] === '0064' &&
    hextets[1] === 'ff9b' &&
    hextets[2] === '0000' &&
    hextets[3] === '0000' &&
    hextets[4] === '0000' &&
    hextets[5] === '0000'
  const isLocalUse =
    hextets[0] === '0064' &&
    hextets[1] === 'ff9b' &&
    hextets[2] === '0001'
  if (!isWellKnown && !isLocalUse) return null
  const high = Number.parseInt(hextets[6], 16)
  const low = Number.parseInt(hextets[7], 16)
  if (Number.isNaN(high) || Number.isNaN(low)) return null
  const a = (high >> 8) & 0xff
  const b = high & 0xff
  const c = (low >> 8) & 0xff
  const d = low & 0xff
  return `${a}.${b}.${c}.${d}`
}

// expandIPv6 returns the canonical 8-hextet, zero-padded form of an IPv6
// literal (without brackets, without zone id), or null if the input doesn't
// parse. Used so nat64MappedV4 can index hextet positions deterministically.
function expandIPv6(ip) {
  if (typeof ip !== 'string') return null
  const bare = ip.split('%')[0]
  if (net.isIP(bare) !== 6) return null
  // Split on '::' once. WHATWG-canonical v6 has at most one.
  const dcIdx = bare.indexOf('::')
  let head, tail
  if (dcIdx === -1) {
    head = bare.split(':')
    tail = []
  } else {
    head = bare.slice(0, dcIdx) ? bare.slice(0, dcIdx).split(':') : []
    tail = bare.slice(dcIdx + 2) ? bare.slice(dcIdx + 2).split(':') : []
  }
  // The tail's last hextet may itself be a v4 dotted-quad (e.g.
  // 64:ff9b::8.8.8.8). Convert to two hextets so the count is correct.
  const expandTail = []
  for (const h of tail) {
    if (h.includes('.')) {
      const parts = h.split('.').map(n => Number.parseInt(n, 10))
      if (parts.length !== 4 || parts.some(n => Number.isNaN(n) || n < 0 || n > 255)) return null
      const hi = ((parts[0] << 8) | parts[1]).toString(16)
      const lo = ((parts[2] << 8) | parts[3]).toString(16)
      expandTail.push(hi, lo)
    } else {
      expandTail.push(h)
    }
  }
  const expandHead = []
  for (const h of head) {
    if (h.includes('.')) {
      const parts = h.split('.').map(n => Number.parseInt(n, 10))
      if (parts.length !== 4 || parts.some(n => Number.isNaN(n) || n < 0 || n > 255)) return null
      const hi = ((parts[0] << 8) | parts[1]).toString(16)
      const lo = ((parts[2] << 8) | parts[3]).toString(16)
      expandHead.push(hi, lo)
    } else {
      expandHead.push(h)
    }
  }
  const missing = 8 - expandHead.length - expandTail.length
  if (missing < 0) return null
  const filler = new Array(missing).fill('0')
  const all = [...expandHead, ...filler, ...expandTail]
  if (all.length !== 8) return null
  return all.map(h => (h || '0').padStart(4, '0')).join(':')
}

// Returns true if the IP literal falls inside a loopback, link-local, private,
// unique-local, or otherwise non-routable range that we forbid by default.
function isPrivateIP(ip) {
  const family = net.isIP(ip)
  if (family === 4) {
    const parts = ip.split('.').map(n => Number.parseInt(n, 10))
    if (parts.length !== 4 || parts.some(n => Number.isNaN(n))) return true
    const [a, b] = parts
    if (a === 127) return true                       // 127.0.0.0/8
    if (a === 10) return true                        // 10.0.0.0/8
    if (a === 172 && b >= 16 && b <= 31) return true // 172.16.0.0/12
    if (a === 192 && b === 168) return true          // 192.168.0.0/16
    if (a === 169 && b === 254) return true          // 169.254.0.0/16
    if (a === 0) return true                         // 0.0.0.0/8
    if (a >= 224) return true                        // multicast + reserved
    return false
  }
  if (family === 6) {
    const lower = ip.toLowerCase()
    // Strip zone id if present
    const bare = lower.split('%')[0]
    if (bare === '::1') return true                  // loopback
    if (bare === '::') return true                   // unspecified
    // IPv4-mapped IPv6 — re-check the v4 portion
    if (bare.startsWith('::ffff:')) {
      const v4 = bare.slice(7)
      if (net.isIP(v4) === 4) return isPrivateIP(v4)
    }
    // RFC 6052 / RFC 8215 NAT64 — re-check the embedded v4 portion. Without
    // this, a malicious resolver returning 64:ff9b::a9fe:a9fe slips past
    // every check below because the address is technically just a public v6.
    const nat64v4 = nat64MappedV4(bare)
    if (nat64v4 !== null && isPrivateIP(nat64v4)) return true
    // fc00::/7 — unique local addresses (fc.. or fd..)
    if (/^f[cd][0-9a-f]{2}:/.test(bare)) return true
    // fe80::/10 — link-local
    if (/^fe[89ab][0-9a-f]:/.test(bare)) return true
    // ff00::/8 — multicast
    if (bare.startsWith('ff')) return true
    return false
  }
  // Not parseable as an IP — refuse by default.
  return true
}

// stripIPv6Brackets removes the surrounding [...] from a URL hostname when
// the host is an IPv6 literal. WHATWG URL keeps brackets in `hostname`, but
// `dns.lookup` and `net.isIP` reject the bracketed form. Returning the bare
// host lets us run both checks against the same string.
function stripIPv6Brackets(host) {
  if (host.startsWith('[') && host.endsWith(']')) {
    return host.slice(1, -1)
  }
  return host
}

async function safeFetch(url, options) {
  const u = new URL(url)
  if (u.protocol !== 'http:' && u.protocol !== 'https:') {
    throw new Error('only http(s) URLs allowed')
  }

  // hostname for v6 literals comes back as '[::ffff:127.0.0.1]' — without
  // stripping the brackets, dns.lookup throws ENOTFOUND and we'd fall
  // through to fetch, which DOES handle the brackets, and we'd never have
  // checked the address. Strip first.
  const host = stripIPv6Brackets(u.hostname)

  if (process.env.N8N_BRIDGE_ALLOW_PRIVATE_IPS === 'true') {
    return fetch(url, { redirect: 'manual', ...options })
  }

  // Resolve once, validate once, then pin connect() to the validated IP via
  // a custom Agent.lookup. This closes the validate→connect TOCTOU window
  // that a rebinding resolver could otherwise exploit: if our DNS lookup
  // says 8.8.8.8 and the next lookup (during fetch) says 127.0.0.1, fetch
  // would happily connect to loopback. By forcing our Agent.lookup to
  // return the IP we already validated, the connection cannot reach a
  // different address than the one we authorised.
  let addrs
  if (net.isIP(host)) {
    if (isPrivateIP(host)) {
      throw new Error(`refusing to connect to private IP ${host}`)
    }
    addrs = [{ address: host, family: net.isIP(host) }]
  } else {
    addrs = await dnsPromises.lookup(host, { all: true })
    for (const a of addrs) {
      if (isPrivateIP(a.address)) {
        throw new Error(`refusing to connect to private IP ${a.address}`)
      }
    }
  }

  if (addrs.length === 0) {
    throw new Error(`no addresses for ${host}`)
  }

  // Try addresses in order until one succeeds. This fixes a long-standing
  // dual-stack pitfall where a host has both v6 and v4 records but the v6
  // path is broken (or vice versa) — we'd silently fail the whole request
  // if we only attempted the first address.
  let lastErr
  for (const pinned of addrs) {
    const lookup = (_hostname, _opts, cb) => cb(null, pinned.address, pinned.family)
    const agent = u.protocol === 'https:'
      ? new https.Agent({ lookup })
      : new http.Agent({ lookup })

    try {
      // Refuse to follow redirects automatically — a 30x to a private IP would
      // bypass the lookup we just did. Caller can re-issue with the new URL after
      // running it through safeFetch again if they really want to follow.
      //
      // node's global fetch (undici) does NOT respect a Node-style http.Agent
      // passed via `agent`. We fall back to per-protocol primitives for the
      // pinned-IP path.
      return await fetchWithAgent(url, { redirect: 'manual', ...options }, agent, host)
    } catch (e) {
      lastErr = e
      // Fall through to next address.
    }
  }
  throw lastErr || new Error(`all addresses for ${host} failed`)
}

// fetchWithAgent issues an HTTP(S) request using a pinned-lookup Agent and
// returns a Response-shaped object compatible with the call sites in
// helpers.httpRequest (we only use .json() / .text() / .status). Using
// node:http directly here is the simplest way to make Agent.lookup actually
// take effect — undici fetch ignores the legacy `agent` option.
//
// Defends against a hostile/stuck upstream by:
//   * capping accumulated body bytes at UPSTREAM_MAX_BODY_BYTES (16 MiB),
//     destroying the request immediately on overflow so we don't sit
//     forever buffering a multi-gigabyte stream into memory.
//   * setting socket inactivity timeout via req.setTimeout() to
//     UPSTREAM_TIMEOUT_MS so a node holding the connection open forever
//     can't pin a worker.
function fetchWithAgent(urlStr, options, agent, originalHost) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr)
    const lib = u.protocol === 'https:' ? https : http
    const reqOpts = {
      method: options.method || 'GET',
      protocol: u.protocol,
      hostname: stripIPv6Brackets(u.hostname),
      port: u.port || (u.protocol === 'https:' ? 443 : 80),
      path: `${u.pathname}${u.search}`,
      headers: { ...(options.headers || {}) },
      agent,
    }
    // Set Host header to the original hostname so virtual hosts on the far
    // end resolve correctly even though we're connecting to an IP literal.
    if (!reqOpts.headers.host && !reqOpts.headers.Host) {
      reqOpts.headers.host = originalHost + (u.port ? `:${u.port}` : '')
    }
    if (u.protocol === 'https:') {
      // SNI must use the original hostname, not the pinned IP.
      reqOpts.servername = originalHost
    }

    let settled = false
    const settleReject = err => {
      if (settled) return
      settled = true
      reject(err)
    }
    const settleResolve = value => {
      if (settled) return
      settled = true
      resolve(value)
    }

    const req = lib.request(reqOpts, res => {
      const chunks = []
      let total = 0
      let aborted = false
      res.on('data', chunk => {
        if (aborted) return
        total += chunk.length
        if (total > UPSTREAM_MAX_BODY_BYTES) {
          aborted = true
          // Destroy both the request and the response so the socket is
          // returned to the pool (or closed) instead of draining
          // megabytes we'll throw away anyway.
          req.destroy(new Error('upstream response too large'))
          res.destroy()
          return
        }
        chunks.push(chunk)
      })
      res.on('end', () => {
        if (aborted) return
        const body = Buffer.concat(chunks)
        settleResolve({
          status: res.statusCode,
          ok: res.statusCode >= 200 && res.statusCode < 300,
          headers: res.headers,
          json: async () => JSON.parse(body.toString('utf8')),
          text: async () => body.toString('utf8'),
        })
      })
      res.on('error', settleReject)
    })
    req.on('error', settleReject)
    // Socket-inactivity timeout — fires only when the socket has been idle
    // for the configured duration, then we tear down the request explicitly.
    if (UPSTREAM_TIMEOUT_MS > 0) {
      req.setTimeout(UPSTREAM_TIMEOUT_MS, () => {
        req.destroy(new Error('upstream timeout'))
      })
    }
    if (options.body) {
      req.write(options.body)
    }
    req.end()
  })
}

// --- Node loading -------------------------------------------------------------

// Discover and load n8n packages from node_modules. Called on startup; only
// packages whose names match `n8n-nodes-*` AND appear in N8N_ALLOWED_PACKAGES
// will be loaded.
function discoverNodes() {
  // fileURLToPath handles URL-encoded paths (spaces, %20, non-ASCII) and the
  // platform-specific drive-letter path on Windows; the previous
  // string-replace approach silently corrupted any of those.
  const nodeModules = join(dirname(fileURLToPath(import.meta.url)), 'node_modules')
  if (!existsSync(nodeModules)) return

  let entries
  try {
    entries = readdirSync(nodeModules)
  } catch (e) {
    console.warn(`discoverNodes: cannot read ${nodeModules}: ${e.message}`)
    return
  }

  for (const entry of entries) {
    if (!entry.startsWith('n8n-nodes-')) continue
    if (!allowedPackages.has(entry)) {
      console.log(`discoverNodes: skipping ${entry} (not in N8N_ALLOWED_PACKAGES)`)
      continue
    }
    try {
      loadPackage(entry)
    } catch (e) {
      console.warn(`discoverNodes: failed to load ${entry}: ${e.message}`)
    }
  }
}

// Pick the node class out of a freshly required module. Prefers `mod.default`,
// otherwise scans named exports for a class whose prototype has a `description`
// property (the n8n contract).
function pickNodeClass(mod, packageName) {
  let NodeClass = mod.default
  if (!NodeClass) {
    for (const key of Object.keys(mod)) {
      const candidate = mod[key]
      if (
        typeof candidate === 'function' &&
        candidate.prototype &&
        candidate.prototype.description
      ) {
        NodeClass = candidate
        break
      }
    }
  }
  if (!NodeClass || typeof NodeClass !== 'function') {
    throw new Error(`no node class with .description found in ${packageName}`)
  }
  return NodeClass
}

// Load a specific n8n package
function loadPackage(packageName) {
  if (!allowedPackages.has(packageName)) {
    console.warn(`Rejected package load for ${packageName}: not in N8N_ALLOWED_PACKAGES`)
    return []
  }

  try {
    const pkg = require(`${packageName}/package.json`)
    const n8nConfig = pkg.n8n
    if (!n8nConfig?.nodes) {
      console.log(`${packageName}: no n8n.nodes config found`)
      return []
    }

    const descriptions = []
    for (const nodePath of n8nConfig.nodes) {
      try {
        const fullPath = require.resolve(`${packageName}/${nodePath}`)
        const mod = require(fullPath)
        const NodeClass = pickNodeClass(mod, packageName)
        const instance = new NodeClass()
        if (instance.description) {
          loadedNodes.set(instance.description.name, {
            description: instance.description,
            NodeClass,
            instance,
            packageName,
          })
          descriptions.push(instance.description)
          console.log(`  Loaded: ${instance.description.displayName} (${instance.description.name})`)
        }
      } catch (e) {
        console.warn(`  Failed to load ${nodePath}: ${e.message}`)
      }
    }
    return descriptions
  } catch (e) {
    console.error(`Failed to load package ${packageName}: ${e.message}`)
    return []
  }
}

// --- Routes -------------------------------------------------------------------

// GET /describe — returns all loaded node descriptions
app.get('/describe', (req, res) => {
  const descriptions = []
  for (const [, { description, packageName }] of loadedNodes) {
    descriptions.push({ ...description, _package: packageName })
  }
  res.json({ nodes: descriptions, count: descriptions.length })
})

// GET /describe/:name — returns a single node description
app.get('/describe/:name', (req, res) => {
  const entry = loadedNodes.get(req.params.name)
  if (!entry) {
    return res.status(404).json({ error: `Node ${req.params.name} not found` })
  }
  res.json(entry.description)
})

// POST /load — load an n8n package by name
app.post('/load', (req, res) => {
  const { packageName } = req.body
  if (!packageName) {
    return res.status(400).json({ error: 'packageName required' })
  }
  const descriptions = loadPackage(packageName)
  res.json({ loaded: descriptions.length, nodes: descriptions.map(d => d.displayName) })
})

// POST /execute — execute a node
app.post('/execute', async (req, res) => {
  const { nodeName, parameters, inputData, credentials } = req.body
  const entry = loadedNodes.get(nodeName)
  if (!entry) {
    return res.status(404).json({ error: `Node ${nodeName} not loaded` })
  }

  let timer
  try {
    // Reuse the cached instance loaded at /load time to avoid double-instantiating.
    const instance = entry.instance
    const mockContext = createMockContext(parameters, inputData, credentials)

    if (typeof instance.execute !== 'function') {
      return res.status(400).json({ error: 'Node has no execute method' })
    }

    const timeoutPromise = new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`node execute timed out after ${EXECUTE_TIMEOUT_MS}ms`)),
        EXECUTE_TIMEOUT_MS,
      )
    })

    const result = await Promise.race([
      instance.execute.call(mockContext),
      timeoutPromise,
    ])
    res.json({ success: true, data: result })
  } catch (e) {
    console.error(`Node execution failed: ${e.message}`)
    res.status(500).json({ error: 'node execution failed' })
  } finally {
    if (timer) clearTimeout(timer)
  }
})

// GET /health
app.get('/health', (req, res) => {
  res.json({ status: 'ok', loadedNodes: loadedNodes.size })
})

function createMockContext(parameters, inputData, credentials) {
  const items = inputData || [{ json: {} }]
  return {
    getInputData() { return items },
    getNodeParameter(name, index = 0) {
      // Per-input-item access first, then a flat fallback. The Array.isArray
      // guard is load-bearing: if parameters[name] is a string like
      // "https://api.example.com", parameters[name][index] would index into
      // the string and return a single character (e.g. "h") instead of the
      // expected scalar.
      const v = parameters?.[name]
      if (Array.isArray(v)) return v[index]
      return v
    },
    getCredentials(name) { return credentials || {} },
    helpers: {
      async httpRequest(options) {
        const target = options.url ?? `${options.baseURL ?? ''}${options.uri ?? ''}`
        if (!target) throw new Error('httpRequest: no URL provided')
        const resp = await safeFetch(target, {
          method: options.method || 'GET',
          headers: options.headers || {},
          body: options.body ? JSON.stringify(options.body) : undefined,
        })
        return resp.json()
      },
      async httpRequestWithAuthentication(credType, options) {
        return this.httpRequest(options)
      },
      constructExecutionMetaData(items) { return items },
    },
    continueOnFail() { return false },
  }
}

discoverNodes()

const server = app.listen(PORT, HOST, () => {
  console.log(`n8n Bridge listening on ${HOST}:${PORT}`)
  console.log(`  GET  /health`)
  console.log(`  GET  /describe`)
  console.log(`  POST /load { packageName }`)
  console.log(`  POST /execute { nodeName, parameters, inputData, credentials }`)
})

// Bound timers on the underlying HTTP server so a misbehaving client cannot
// hold a connection open forever.
server.requestTimeout = 120000
server.headersTimeout = 65000
