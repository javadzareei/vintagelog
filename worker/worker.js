// vintagelog optional Cloudflare Worker (standard Web APIs only, zero runtime dependencies).
//
// On its Cron Triggers, the Worker fetches every HTTPS endpoint declared in VINTAGELOG_SOURCES
// (validated against VINTAGELOG_ALLOWED_ORIGINS, no embedded credentials, no redirects, egress
// restrictions) using bounded retries with exponential backoff (403 and 451 are recorded, never
// retried or worked around; body-read failures after HTTP 200 are retried like transport errors)
// and stores each raw response with its timestamps and attempt log in the KV namespace bound as
// VINTAGELOG_KV. It performs no parsing. At most FETCH_CONCURRENCY = 6 sources are fetched at
// once. A Retry-After longer than MAX_WAIT_MS = 60 s ends that source's retries instead of being
// shortened, and each source stops retrying once SOURCE_DEADLINE_MS = 10 minutes have passed.
// worker/fetch-policy-vectors.json holds retry cases that the Python fetcher must match too.
//
// GET /runs paginates responses by encoded UTF-8 byte budget (MAX_WIRE_BYTES = 8 MiB, shared with
// the Python client). Any single run exceeding MAX_WIRE_BYTES is reported in `unsupported` with its
// run_id, listed keys whose values are not yet readable are reported in `unreadable_runs`, and
// keys under run/ that are not run ids are reported in `invalid_keys` (at most 100 per response).
// Each response lists at most one KV page (up to KV_LIST_LIMIT = 1000 keys) and caps kv.get()
// reads at MAX_READ_KEYS = 32 per response. Continue with `after=next_cursor` and the optional
// opaque `continuation` value, including when a page has no readable runs.
//
// GET /runs authenticates callers via an RS256 GitHub OIDC JWT matching OIDC_REPOSITORY,
// OIDC_REPOSITORY_OWNER_ID, exact-match OIDC_WORKFLOW_REFS (never prefix matching), OIDC_AUDIENCE,
// optional OIDC_REPOSITORY_ID, optional OIDC_JOB_WORKFLOW_REFS, and finite NumericDate checks with
// 60 seconds of clock-skew leeway (plus optional OIDC_MAX_TOKEN_AGE_S). Note: any authorized job
// can read all retained runs stored in the Worker's VINTAGELOG_KV binding; use a dedicated KV
// namespace (and Worker deployment) per OIDC audience or trust boundary.
//
// Required Worker bindings / environment variables:
//   VINTAGELOG_KV               Cloudflare KV namespace binding
//   VINTAGELOG_SOURCES          JSON array of [id, url] or {id, url, headers?} entries (https only)
//   VINTAGELOG_ALLOWED_ORIGINS  JSON array or comma-separated list of allowed https:// source origins
//   OIDC_REPOSITORY             Expected GitHub repository ("owner/repo")
//   OIDC_REPOSITORY_OWNER_ID    Expected GitHub numeric owner id string
//   OIDC_WORKFLOW_REFS          JSON array or comma-separated exact protected workflow refs
//                               (e.g. "owner/repo/.github/workflows/collect.yml@refs/heads/main")
//
// Optional environment variables:
//   OIDC_REPOSITORY_ID          Expected GitHub numeric repository_id string
//   OIDC_JOB_WORKFLOW_REFS      JSON array or comma-separated exact job_workflow_ref values
//   OIDC_AUDIENCE               Expected JWT audience (default: "vintagelog")
//   OIDC_ISSUER                 OIDC issuer origin (default: "https://token.actions.githubusercontent.com")
//   OIDC_MAX_TOKEN_AGE_S        Maximum token age in seconds from iat (optional)
//   USER_AGENT                  HTTP User-Agent sent to upstream sources
//   KEEP_S                      KV entry expiration in seconds (default: 7776000 = 90 days)
//   JWKS_TTL_S                  JWKS cache TTL in seconds (clamped to [1, 86400], default: 3600)
//
// Tests: node --test worker/worker.test.mjs

export const PACKAGE_VERSION = "0.1.2";
export const VERSION = `vintagelog-worker-${PACKAGE_VERSION}`;
export const DEFAULT_USER_AGENT = `vintagelog-worker/${PACKAGE_VERSION} (point-in-time data collector; Cloudflare Worker)`;
const DEFAULT_OIDC_ISSUER = "https://token.actions.githubusercontent.com";
const DEFAULT_OIDC_AUDIENCE = "vintagelog";
const DEFAULT_KEEP_S = 90 * 86400;
const DEFAULT_JWKS_TTL_S = 3600;
const MIN_JWKS_TTL_S = 1;
const MAX_JWKS_TTL_S = 86400;
const FORCE_REFRESH_COOLDOWN_S = 60;
const CLOCK_SKEW_S = 60;

const ATTEMPTS = 5;
const BASE_DELAY_MS = 3000;
const MAX_WAIT_MS = 60000;
const TIMEOUT_MS = 20000;
// One source's attempts and waits together; matches the Python collector's default deadline.
const SOURCE_DEADLINE_MS = 600000;
// Workers allow six simultaneous outgoing connections per invocation.
const FETCH_CONCURRENCY = 6;
// KV key names under run/ that are not run ids are reported, at most this many per response.
const MAX_INVALID_KEYS = 100;
const JWKS_TIMEOUT_MS = 10000;
const MAX_BYTES = 8 * 1024 * 1024;
const MAX_WIRE_BYTES = 8 * 1024 * 1024;
const MAX_JWKS_BYTES = 256 * 1024;
const RETRY_STATUS = new Set([429, 500, 502, 503, 504]);
const TERMINAL_REFUSAL_STATUS = new Set([403, 451]);
const KV_LIST_LIMIT = 1000;
const MAX_READ_KEYS = 32;
const MAX_CONTINUATION_LENGTH = 4096;
const FORBIDDEN_SOURCE_HEADERS = new Set(["host", "content-length", "transfer-encoding", "connection"]);

const UTF8_ENCODER = new TextEncoder();
const IN_FLIGHT_JWKS = new WeakMap();

function defaultCache() {
  return typeof caches !== "undefined" && caches && caches.default ? caches.default : null;
}

const DEFAULT_DEPS = {
  fetch: (url, init) => fetch(url, init),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  now: () => new Date(),
  random: () => Math.random(),
  getCache: defaultCache,
};

// Tests inject deterministic clock, sleep, fetch, and cache via env.TEST_DEPS.
function deps(env) {
  if (!env || !env.TEST_DEPS) return DEFAULT_DEPS;
  return {
    ...DEFAULT_DEPS,
    ...env.TEST_DEPS,
    getCache: env.TEST_DEPS.cache !== undefined ? () => env.TEST_DEPS.cache : DEFAULT_DEPS.getCache,
  };
}

const RUN_ID_RE = /^\d{8}T\d{6}Z(?:-(?:\d{6}-)?[0-9a-f]{4,32})?$/;
const SOURCE_ID_RE = /^[A-Za-z0-9_.-]+$/;
const MIN_KEEP_S = 60;

// Date counts whole milliseconds; report that precision rather than padding it to microseconds.
const iso = (d) => d.toISOString();
const isoSeconds = (d) => d.toISOString().replace(/\.\d{3}Z$/, "Z");

function utf8Bytes(str) {
  return UTF8_ENCODER.encode(str).byteLength;
}

function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function randomHex(bytes, d) {
  if (d && typeof d.randomHex === "function") return d.randomHex(bytes);
  const arr = new Uint8Array(bytes);
  crypto.getRandomValues(arr);
  return Array.from(arr, (b) => b.toString(16).padStart(2, "0")).join("");
}

function makeRunId(dt, d) {
  const s = dt.toISOString();
  const base = s.slice(0, 19).replace(/[-:]/g, "");
  const us = `${s.slice(20, 23)}000`;
  return `${base}Z-${us}-${randomHex(4, d)}`;
}

function positiveNumber(raw, fallback) {
  if (raw === undefined || raw === null || raw === "") return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function parseKeepSeconds(raw) {
  if (raw === undefined || raw === null || String(raw).trim() === "") return DEFAULT_KEEP_S;
  const n = Number(String(raw).trim());
  if (!Number.isInteger(n) || n < MIN_KEEP_S) {
    throw new Error(`KEEP_S must be an integer >= ${MIN_KEEP_S}`);
  }
  return n;
}

function mergeHeaders(defaults, overrides) {
  const out = {};
  const keyByLower = new Map();
  for (const [k, v] of Object.entries(defaults)) {
    const low = k.toLowerCase();
    out[k] = v;
    keyByLower.set(low, k);
  }
  for (const [k, v] of Object.entries(overrides)) {
    const low = k.toLowerCase();
    const prev = keyByLower.get(low);
    if (prev !== undefined && prev !== k) {
      delete out[prev];
    }
    out[k] = v;
    keyByLower.set(low, k);
  }
  return out;
}

function parseListValue(raw) {
  if (Array.isArray(raw)) return raw.map((x) => String(x).trim()).filter(Boolean);
  if (typeof raw !== "string") return [];
  const trimmed = raw.trim();
  if (!trimmed) return [];
  if (trimmed.startsWith("[")) {
    const parsed = JSON.parse(trimmed);
    if (!Array.isArray(parsed)) throw new Error("expected JSON array");
    return parsed.map((x) => String(x).trim()).filter(Boolean);
  }
  return trimmed
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean);
}

// Parse one IPv4 part the way URL parsers do: decimal, 0x hex or leading-zero octal.
function parseIpv4Part(part) {
  if (/^0x[0-9a-f]*$/i.test(part)) return part.length === 2 ? 0 : parseInt(part.slice(2), 16);
  if (/^0[0-7]+$/.test(part)) return parseInt(part.slice(1), 8);
  if (/^(0|[1-9]\d*)$/.test(part)) return Number(part);
  return NaN;
}

// Return the IPv4 address as a 32-bit number for any numeric host form (127.0.0.1, 2130706433,
// 0x7f.1, 0177.0.0.1), or null when the host is not a numeric IPv4 address.
function ipv4Number(host) {
  const parts = host.split(".");
  if (parts.length < 1 || parts.length > 4 || parts.some((p) => p === "")) return null;
  const nums = parts.map(parseIpv4Part);
  if (nums.some((n) => !Number.isFinite(n) || n < 0)) return null;
  const last = nums.pop();
  if (nums.some((n) => n > 255) || last >= 2 ** (8 * (4 - nums.length))) return null;
  let value = 0;
  for (const n of nums) value = value * 256 + n;
  return value * 2 ** (8 * (4 - nums.length)) + last;
}

function isDisallowedIpv4(value) {
  const a = Math.floor(value / 2 ** 24);
  const b = Math.floor(value / 2 ** 16) % 256;
  const c = Math.floor(value / 2 ** 8) % 256;
  if (a === 0 || a === 10 || a === 127) return true; // this network, private, loopback
  if (a === 169 && b === 254) return true; // link-local
  if (a === 172 && b >= 16 && b <= 31) return true; // private
  if (a === 192 && b === 168) return true; // private
  if (a === 100 && b >= 64 && b <= 127) return true; // shared address space
  if (a === 192 && b === 0 && c === 0) return true; // IETF protocol assignments
  if (a === 198 && (b === 18 || b === 19)) return true; // benchmarking
  if (a >= 224) return true; // multicast, reserved, broadcast
  return false;
}

// Expand an IPv6 literal into eight 16-bit groups, or return null if it does not parse.
function ipv6Groups(host) {
  let text = host;
  const tail = /(\d+\.\d+\.\d+\.\d+)$/.exec(text);
  if (tail) {
    const v4 = ipv4Number(tail[1]);
    if (v4 === null) return null;
    text = `${text.slice(0, -tail[1].length)}${Math.floor(v4 / 65536).toString(16)}:${(v4 % 65536).toString(16)}`;
  }
  const halves = text.split("::");
  if (halves.length > 2) return null;
  const head = halves[0] ? halves[0].split(":") : [];
  const rest = halves.length === 2 && halves[1] ? halves[1].split(":") : [];
  const missing = 8 - head.length - rest.length;
  if (halves.length === 1 ? missing !== 0 : missing < 1) return null;
  const all = [...head, ...Array(halves.length === 2 ? missing : 0).fill("0"), ...rest];
  if (all.some((g) => !/^[0-9a-f]{1,4}$/.test(g))) return null;
  return all.map((g) => parseInt(g, 16));
}

function isDisallowedHost(hostname) {
  const raw = hostname.toLowerCase().replace(/^\[|\]$/g, "");
  const host = raw.replace(/\.+$/, "");
  if (!host) return true;
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (host.includes(":")) {
    const g = ipv6Groups(host);
    if (g === null) return true;
    const embedded = g[6] * 65536 + g[7];
    if (g.every((x) => x === 0)) return true; // ::
    if (g.slice(0, 7).every((x) => x === 0) && g[7] === 1) return true; // ::1
    if (g.slice(0, 6).every((x) => x === 0)) return true; // IPv4-compatible ::a.b.c.d
    if (g.slice(0, 5).every((x) => x === 0) && g[5] === 0xffff) return true; // IPv4-mapped
    if (g[0] === 0x64 && g[1] === 0xff9b) return isDisallowedIpv4(embedded); // NAT64
    if (g[0] === 0x2002) return isDisallowedIpv4(g[1] * 65536 + g[2]); // 6to4
    if ((g[0] & 0xffc0) === 0xfe80) return true; // link-local
    if ((g[0] & 0xfe00) === 0xfc00) return true; // unique-local
    if ((g[0] & 0xff00) === 0xff00) return true; // multicast
    return false;
  }
  const v4 = ipv4Number(host);
  if (v4 !== null) return isDisallowedIpv4(v4);
  return false;
}

function parseHttpsOrigin(raw, label) {
  let u;
  try {
    u = new URL(String(raw).trim());
  } catch {
    throw new Error(`${label}: invalid URL`);
  }
  if (u.protocol !== "https:" || !u.hostname || u.username || u.password || u.port || u.search || u.hash) {
    throw new Error(`${label}: must be a plain https:// origin without credentials, port, or query`);
  }
  if (u.pathname !== "" && u.pathname !== "/") {
    throw new Error(`${label}: origin must not include a path`);
  }
  if (isDisallowedHost(u.hostname)) {
    throw new Error(`${label}: disallowed host`);
  }
  return u.origin.toLowerCase();
}

function parseAllowedOrigins(raw) {
  if (!raw) throw new Error("VINTAGELOG_ALLOWED_ORIGINS environment variable is not configured");
  let items;
  try {
    items = parseListValue(raw);
  } catch (e) {
    throw new Error(`VINTAGELOG_ALLOWED_ORIGINS is invalid: ${e.message}`);
  }
  if (items.length === 0) {
    throw new Error("VINTAGELOG_ALLOWED_ORIGINS must contain at least one https:// origin");
  }
  return new Set(items.map((item, idx) => parseHttpsOrigin(item, `VINTAGELOG_ALLOWED_ORIGINS[${idx}]`)));
}

function parseSources(raw, allowedOrigins) {
  if (!raw) throw new Error("VINTAGELOG_SOURCES environment variable is not configured");
  let parsed;
  try {
    parsed = typeof raw === "string" ? JSON.parse(raw) : raw;
  } catch (e) {
    throw new Error(`VINTAGELOG_SOURCES is not valid JSON: ${e.message}`);
  }
  if (!Array.isArray(parsed) || parsed.length === 0) {
    throw new Error("VINTAGELOG_SOURCES must be a non-empty JSON array");
  }
  const seenIds = new Set();
  return parsed.map((item, idx) => {
    let id;
    let url;
    let headers = {};
    if (Array.isArray(item) && item.length >= 2) {
      [id, url] = item;
    } else if (isPlainObject(item)) {
      id = item.id;
      url = item.url;
      if (item.headers !== undefined) {
        if (!isPlainObject(item.headers)) {
          throw new Error(`VINTAGELOG_SOURCES[${idx}]: headers must be an object`);
        }
        headers = item.headers;
      }
    }
    if (typeof id !== "string" || !SOURCE_ID_RE.test(id) || id === "." || id === "..") {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: invalid source id`);
    }
    if (seenIds.has(id)) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: duplicate source id ${id}`);
    }
    seenIds.add(id);
    if (typeof url !== "string") {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: url must be an https:// string`);
    }
    let u;
    try {
      u = new URL(url);
    } catch {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: invalid url`);
    }
    if (u.protocol !== "https:" || !u.hostname) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: url must use https://`);
    }
    if (u.username || u.password) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: credentials in url are not allowed`);
    }
    if (u.hash) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: fragments in url are not allowed`);
    }
    if (isDisallowedHost(u.hostname)) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: disallowed source host`);
    }
    if (!allowedOrigins.has(u.origin.toLowerCase())) {
      throw new Error(`VINTAGELOG_SOURCES[${idx}]: origin ${u.origin} is not in VINTAGELOG_ALLOWED_ORIGINS`);
    }
    const cleanHeaders = {};
    for (const [k, v] of Object.entries(headers)) {
      if (typeof v !== "string" || /[\r\n]/.test(k) || /[\r\n]/.test(v)) {
        throw new Error(`VINTAGELOG_SOURCES[${idx}]: invalid header ${k}`);
      }
      if (FORBIDDEN_SOURCE_HEADERS.has(k.toLowerCase())) {
        throw new Error(`VINTAGELOG_SOURCES[${idx}]: header ${k} cannot be overridden`);
      }
      cleanHeaders[k] = v;
    }
    return { id, url, headers: mergeHeaders({}, cleanHeaders) };
  });
}

function parseExactWorkflowRefs(raw, name) {
  if (!raw) throw new Error(`${name} must be configured`);
  let refs;
  try {
    refs = parseListValue(raw);
  } catch (e) {
    throw new Error(`${name} is invalid: ${e.message}`);
  }
  if (refs.length === 0) throw new Error(`${name} must list at least one exact workflow ref`);
  for (const ref of refs) {
    const at = ref.indexOf("@");
    if (at <= 0 || at === ref.length - 1 || !ref.slice(at + 1).startsWith("refs/") || ref.includes("*")) {
      throw new Error(`${name}: workflow ref must be exact (owner/repo/.github/workflows/file.yml@refs/...)`);
    }
  }
  return refs;
}

function readOidcConfig(env) {
  const repository = env && env.OIDC_REPOSITORY ? String(env.OIDC_REPOSITORY).trim() : "";
  const ownerId = env && env.OIDC_REPOSITORY_OWNER_ID ? String(env.OIDC_REPOSITORY_OWNER_ID).trim() : "";
  const rawWorkflowRefs = env && env.OIDC_WORKFLOW_REFS;
  if (!repository || !ownerId || !rawWorkflowRefs) {
    throw new Error("OIDC_REPOSITORY, OIDC_REPOSITORY_OWNER_ID, and OIDC_WORKFLOW_REFS must be configured");
  }
  const workflowRefs = parseExactWorkflowRefs(rawWorkflowRefs, "OIDC_WORKFLOW_REFS");
  const repositoryId = env && env.OIDC_REPOSITORY_ID ? String(env.OIDC_REPOSITORY_ID).trim() : null;
  const rawJobRefs = env && env.OIDC_JOB_WORKFLOW_REFS;
  const jobWorkflowRefs = rawJobRefs ? parseExactWorkflowRefs(rawJobRefs, "OIDC_JOB_WORKFLOW_REFS") : null;

  const issuerRaw = (env.OIDC_ISSUER && String(env.OIDC_ISSUER).trim()) || DEFAULT_OIDC_ISSUER;
  const issuer = parseHttpsOrigin(issuerRaw, "OIDC_ISSUER");

  let maxTokenAgeSeconds = null;
  if (env.OIDC_MAX_TOKEN_AGE_S !== undefined && String(env.OIDC_MAX_TOKEN_AGE_S).trim() !== "") {
    const age = Number(env.OIDC_MAX_TOKEN_AGE_S);
    if (!Number.isFinite(age) || age <= 0) {
      throw new Error("OIDC_MAX_TOKEN_AGE_S must be a positive finite number");
    }
    maxTokenAgeSeconds = age;
  }

  const ttlRaw = positiveNumber(env.JWKS_TTL_S, DEFAULT_JWKS_TTL_S);
  const jwksTtlSeconds = Math.min(MAX_JWKS_TTL_S, Math.max(MIN_JWKS_TTL_S, ttlRaw));

  return {
    issuer,
    audience: (env.OIDC_AUDIENCE && String(env.OIDC_AUDIENCE).trim()) || DEFAULT_OIDC_AUDIENCE,
    repository,
    repositoryId,
    ownerId,
    workflowRefs,
    jobWorkflowRefs,
    maxTokenAgeSeconds,
    jwksTtlSeconds,
  };
}

function httpDate(value) {
  if (!value) return null;
  const t = Date.parse(value);
  return Number.isNaN(t) ? null : isoSeconds(new Date(t));
}

function retryAfterMs(value, now) {
  if (!value) return null;
  if (/^\d+(\.\d+)?$/.test(value.trim())) return Math.max(0, Number(value) * 1000);
  const t = Date.parse(value);
  return Number.isNaN(t) ? null : Math.max(0, t - now.getTime());
}

async function sha256Hex(buf) {
  const h = new Uint8Array(await crypto.subtle.digest("SHA-256", buf));
  return Array.from(h, (b) => b.toString(16).padStart(2, "0")).join("");
}

function base64(buf) {
  const u = new Uint8Array(buf);
  let s = "";
  for (let i = 0; i < u.length; i += 0x8000) {
    s += String.fromCharCode.apply(null, u.subarray(i, i + 0x8000));
  }
  return btoa(s);
}

function base64urlBytes(s) {
  const b = atob(s.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (s.length % 4)) % 4));
  return Uint8Array.from(b, (c) => c.charCodeAt(0));
}

async function cancelBodyQuietly(resp) {
  try {
    if (resp && resp.body) await resp.body.cancel();
  } catch {
    // Ignore stream cancel errors after capturing status.
  }
}

async function readBoundedBody(resp, maxBytes) {
  if (resp && resp.body && typeof resp.body.getReader === "function") {
    const reader = resp.body.getReader();
    const chunks = [];
    let total = 0;
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (!value) continue;
        const chunk =
          value instanceof Uint8Array
            ? value
            : ArrayBuffer.isView(value)
              ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
              : new Uint8Array(value);
        total += chunk.byteLength;
        if (total > maxBytes) {
          try {
            await reader.cancel();
          } catch {
            // Ignore cancel errors once the byte limit has been exceeded.
          }
          return null;
        }
        chunks.push(chunk);
      }
    } finally {
      reader.releaseLock();
    }
    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out.buffer;
  }
  const buf = await resp.arrayBuffer();
  if (buf.byteLength > maxBytes) return null;
  return buf;
}

export async function fetchSource(source, userAgent, d) {
  const { id, url, headers } = source;
  const out = {
    source: id,
    url,
    http_status: null,
    error: null,
    attempts: [],
    received_at: null,
    server_date: null,
    content_type: null,
    bytes: null,
    body_sha256: null,
    body_b64: null,
  };
  let waited = 0;
  const maxWaitMs = positiveNumber(d.maxWaitMs, MAX_WAIT_MS);
  const deadlineMs = positiveNumber(d.sourceDeadlineMs, SOURCE_DEADLINE_MS);
  const startedMs = d.now().getTime();
  const timeLeft = () => deadlineMs - (d.now().getTime() - startedMs);
  for (let i = 0; i < ATTEMPTS; i++) {
    if (timeLeft() <= 0) {
      out.error = `${out.error}; deadline of ${deadlineMs / 1000}s reached`;
      break;
    }
    const attemptTimeoutMs = Math.min(TIMEOUT_MS, timeLeft());
    const at = iso(d.now());
    let status = null;
    let error = null;
    let retryAfter = null;
    let transportError = false;
    try {
      const resp = await d.fetch(url, {
        headers: mergeHeaders({ "User-Agent": userAgent, Accept: "application/json" }, headers),
        redirect: "manual",
        signal: AbortSignal.timeout(attemptTimeoutMs),
      });
      status = typeof resp.status === "number" ? resp.status : null;
      if (resp.type === "opaqueredirect" || (status !== null && status >= 300 && status < 400)) {
        const reason = status === 304 ? "not modified" : "redirect refused";
        error = status ? `HTTP ${status} (${reason})` : reason;
        await cancelBodyQuietly(resp);
      } else if (status === 200) {
        const buf = await readBoundedBody(resp, MAX_BYTES);
        if (buf === null) {
          error = `response larger than ${MAX_BYTES} bytes`;
        } else {
          out.received_at = iso(d.now());
          out.server_date = httpDate(resp.headers.get("Date"));
          out.content_type = resp.headers.get("Content-Type");
          out.bytes = buf.byteLength;
          out.body_sha256 = await sha256Hex(buf);
          out.body_b64 = base64(buf);
        }
      } else {
        error = `HTTP ${status}`;
        retryAfter = retryAfterMs(resp.headers.get("Retry-After"), d.now());
        await cancelBodyQuietly(resp);
      }
    } catch (e) {
      transportError = true;
      error = `${(e && e.name) || "Error"}: ${(e && e.message) || e}`;
    }
    out.attempts.push({ at, status, error, waited_s: Math.round(waited) / 1000 });
    out.http_status = status;
    out.error = error;
    if (error === null && status === 200) return out;
    const terminalRefusal = TERMINAL_REFUSAL_STATUS.has(status) || (status !== null && status >= 300 && status < 400);
    const retryable = !terminalRefusal && (transportError || status === null || RETRY_STATUS.has(status));
    if (!retryable || i === ATTEMPTS - 1) break;
    if (retryAfter !== null && retryAfter > maxWaitMs) {
      // Respect a long Retry-After by not retrying, rather than by retrying early.
      out.error = `${error}; Retry-After ${retryAfter / 1000}s exceeds the ${maxWaitMs / 1000}s wait limit`;
      break;
    }
    const delay = Math.min(retryAfter ?? BASE_DELAY_MS * 2 ** i + d.random() * 1000, maxWaitMs);
    if (delay >= timeLeft()) {
      out.error = `${error}; deadline of ${deadlineMs / 1000}s reached`;
      break;
    }
    await d.sleep(delay);
    waited = delay;
  }
  return out;
}

async function mapWithConcurrency(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  const lane = async () => {
    while (next < items.length) {
      const i = next++;
      results[i] = await fn(items[i]);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, lane));
  return results;
}

async function collect(env, cron, scheduledTime) {
  if (!env || !env.VINTAGELOG_KV) {
    throw new Error("no KV namespace bound as VINTAGELOG_KV");
  }
  const allowedOrigins = parseAllowedOrigins(env.VINTAGELOG_ALLOWED_ORIGINS);
  const sourceList = parseSources(env.VINTAGELOG_SOURCES, allowedOrigins);
  const userAgent = (env.USER_AGENT && String(env.USER_AGENT).trim()) || DEFAULT_USER_AGENT;
  const keepSeconds = parseKeepSeconds(env.KEEP_S);
  const d = deps(env);
  const started = d.now();
  const concurrency = Math.floor(positiveNumber(d.fetchConcurrency, FETCH_CONCURRENCY));
  const sources = await mapWithConcurrency(sourceList, concurrency, (src) => fetchSource(src, userAgent, d));
  const finished = d.now();
  const rec = {
    schema: 2,
    worker: VERSION,
    run_id: makeRunId(started, d),
    cron: cron || null,
    scheduled_time: scheduledTime == null ? null : iso(new Date(scheduledTime)),
    started: iso(started),
    finished: iso(finished),
    sources,
  };
  // Reserve the full response envelope, including a worst-case escaped KV cursor.
  // Keep the configured source order in the record, shedding the largest bodies first.
  const envelope = JSON.stringify({
    worker: VERSION, now: rec.finished, runs: [], unsupported: [], unreadable_runs: [],
    next_cursor: rec.run_id, continuation: '"'.repeat(MAX_CONTINUATION_LENGTH), more: false,
  });
  const budget = positiveNumber(d.maxWireBytes, MAX_WIRE_BYTES) - utf8Bytes(envelope);
  let encoded = JSON.stringify(rec);
  if (utf8Bytes(encoded) > budget) {
    const candidates = sources.filter(s => s.body_b64).sort((a, b) => b.body_b64.length - a.body_b64.length);
    for (const source of candidates) {
      source.body_b64 = null;
      source.body_sha256 = null;
      source.bytes = null;
      source.error = "response too large to deliver";
      encoded = JSON.stringify(rec);
      if (utf8Bytes(encoded) <= budget) break;
    }
  }
  await env.VINTAGELOG_KV.put(`run/${rec.run_id}`, encoded, { expirationTtl: keepSeconds });
  return rec;
}

function isEligibleRs256Jwk(k) {
  if (!isPlainObject(k)) return false;
  if (k.kty !== "RSA") return false;
  if (typeof k.kid !== "string" || !k.kid) return false;
  if (typeof k.n !== "string" || !k.n || typeof k.e !== "string" || !k.e) return false;
  if (k.use !== undefined && k.use !== "sig") return false;
  if (k.alg !== undefined && k.alg !== "RS256") return false;
  if (k.key_ops !== undefined && (!Array.isArray(k.key_ops) || !k.key_ops.includes("verify"))) return false;
  return true;
}

function findRsaKey(jwks, kid) {
  return ((jwks && jwks.keys) || []).find((k) => k && k.kid === kid && isEligibleRs256Jwk(k)) || null;
}

function validateJwks(jwks) {
  if (!isPlainObject(jwks) || !Array.isArray(jwks.keys) || jwks.keys.length === 0) {
    throw new Error("invalid jwks");
  }
  if (!jwks.keys.some((k) => isEligibleRs256Jwk(k))) {
    throw new Error("jwks has no RS256-eligible key");
  }
}

async function fetchJwks(issuer, d, { ttlSeconds, forceRefresh }) {
  const jwksUrl = `${issuer}/.well-known/jwks`;
  if (new URL(jwksUrl).origin !== issuer) {
    throw new Error("jwks origin mismatch");
  }
  const cache = d.getCache();
  const cacheKey = new Request(jwksUrl);
  const nowMs = d.now().getTime();

  let prevForcedAt = null;
  if (cache) {
    const cached = await cache.match(cacheKey);
    if (cached) {
      const forcedRaw = cached.headers.get("X-Forced-Refresh-At");
      if (forcedRaw !== null) {
        const parsedForced = Number(forcedRaw);
        if (Number.isFinite(parsedForced)) prevForcedAt = parsedForced;
      }
      if (!forceRefresh) {
        const cachedAt = Number(cached.headers.get("X-Cached-At") || "0");
        if (Number.isFinite(cachedAt) && nowMs - cachedAt < ttlSeconds * 1000) {
          const doc = await cached.json();
          validateJwks(doc);
          return { jwks: doc, fromCache: true };
        }
      }
    }
  }

  if (forceRefresh && prevForcedAt !== null && nowMs - prevForcedAt < FORCE_REFRESH_COOLDOWN_S * 1000) {
    throw new Error("jwks forced refresh rate limited");
  }

  let fetchMap = IN_FLIGHT_JWKS.get(d.fetch);
  if (!fetchMap) {
    fetchMap = new Map();
    IN_FLIGHT_JWKS.set(d.fetch, fetchMap);
  }
  const inflightKey = `${jwksUrl}:${forceRefresh ? "force" : "normal"}`;
  let pending = fetchMap.get(inflightKey);
  if (!pending) {
    pending = (async () => {
      const resp = await d.fetch(jwksUrl, {
        headers: { Accept: "application/json" },
        redirect: "manual",
        signal: AbortSignal.timeout(JWKS_TIMEOUT_MS),
      });
      if (resp.type === "opaqueredirect" || (resp.status >= 300 && resp.status < 400)) {
        await cancelBodyQuietly(resp);
        throw new Error("jwks redirect refused");
      }
      if (resp.status !== 200) {
        await cancelBodyQuietly(resp);
        throw new Error(`jwks HTTP ${resp.status}`);
      }
      const buf = await readBoundedBody(resp, MAX_JWKS_BYTES);
      if (buf === null) {
        throw new Error(`jwks larger than ${MAX_JWKS_BYTES} bytes`);
      }
      let jwks;
      try {
        jwks = JSON.parse(new TextDecoder().decode(buf));
      } catch {
        throw new Error("jwks invalid JSON");
      }
      validateJwks(jwks);

      if (cache) {
        const headers = {
          "Content-Type": "application/json",
          "Cache-Control": `public, max-age=${ttlSeconds}`,
          "X-Cached-At": String(nowMs),
        };
        if (forceRefresh) {
          headers["X-Forced-Refresh-At"] = String(nowMs);
        } else if (prevForcedAt !== null) {
          headers["X-Forced-Refresh-At"] = String(prevForcedAt);
        }
        await cache.put(cacheKey, new Response(JSON.stringify(jwks), { headers }));
      }
      return { jwks, fromCache: false };
    })();
    fetchMap.set(inflightKey, pending);
    try {
      return await pending;
    } finally {
      fetchMap.delete(inflightKey);
    }
  }
  return await pending;
}

async function verifyGithubOidc(token, oidc, d) {
  const [h, p, s] = token.split(".");
  const dec = new TextDecoder();
  const header = JSON.parse(dec.decode(base64urlBytes(h)));
  const claims = JSON.parse(dec.decode(base64urlBytes(p)));
  if (!isPlainObject(header) || !isPlainObject(claims)) throw new Error("malformed jwt");
  if (header.alg !== "RS256" || typeof header.kid !== "string" || !header.kid) throw new Error("alg or kid");

  let { jwks, fromCache } = await fetchJwks(oidc.issuer, d, {
    ttlSeconds: oidc.jwksTtlSeconds,
    forceRefresh: false,
  });
  let jwk = findRsaKey(jwks, header.kid);
  if (!jwk && fromCache) {
    ({ jwks } = await fetchJwks(oidc.issuer, d, {
      ttlSeconds: oidc.jwksTtlSeconds,
      forceRefresh: true,
    }));
    jwk = findRsaKey(jwks, header.kid);
  }
  if (!jwk) throw new Error("unknown kid");

  const key = await crypto.subtle.importKey(
    "jwk",
    { kty: "RSA", n: jwk.n, e: jwk.e, alg: "RS256", ext: true },
    { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
    false,
    ["verify"],
  );
  const signed = new TextEncoder().encode(`${h}.${p}`);
  if (!(await crypto.subtle.verify("RSASSA-PKCS1-v1_5", key, base64urlBytes(s), signed))) {
    throw new Error("signature");
  }

  const now = d.now().getTime() / 1000;
  const aud = Array.isArray(claims.aud) ? claims.aud : [claims.aud];
  if (claims.iss !== oidc.issuer) throw new Error("issuer");
  if (!aud.every((a) => typeof a === "string") || !aud.includes(oidc.audience)) {
    throw new Error("audience");
  }
  if (typeof claims.exp !== "number" || !Number.isFinite(claims.exp) || claims.exp < now - CLOCK_SKEW_S) {
    throw new Error("expired");
  }
  if (claims.nbf !== undefined) {
    if (typeof claims.nbf !== "number" || !Number.isFinite(claims.nbf)) {
      throw new Error("malformed nbf");
    }
    if (claims.nbf > now + CLOCK_SKEW_S) throw new Error("not yet valid");
  }
  if (claims.iat !== undefined) {
    if (typeof claims.iat !== "number" || !Number.isFinite(claims.iat)) {
      throw new Error("malformed iat");
    }
    if (claims.iat > now + CLOCK_SKEW_S) throw new Error("issued in future");
  }
  if (oidc.maxTokenAgeSeconds !== null) {
    if (typeof claims.iat !== "number" || !Number.isFinite(claims.iat)) {
      throw new Error("missing iat");
    }
    if (now - claims.iat > oidc.maxTokenAgeSeconds + CLOCK_SKEW_S) {
      throw new Error("token too old");
    }
  }
  if (claims.repository !== oidc.repository || String(claims.repository_owner_id) !== oidc.ownerId) {
    throw new Error("repository");
  }
  if (
    oidc.repositoryId !== null &&
    (claims.repository_id === undefined ||
      claims.repository_id === null ||
      String(claims.repository_id) !== oidc.repositoryId)
  ) {
    throw new Error("repository_id");
  }
  if (typeof claims.workflow_ref !== "string" || !oidc.workflowRefs.includes(claims.workflow_ref)) {
    throw new Error("workflow");
  }
  if (
    oidc.jobWorkflowRefs !== null &&
    (typeof claims.job_workflow_ref !== "string" || !oidc.jobWorkflowRefs.includes(claims.job_workflow_ref))
  ) {
    throw new Error("job_workflow_ref");
  }
  return claims;
}

const reply = (status, text) =>
  new Response(`${text}\n`, { status, headers: { "Content-Type": "text/plain", "Cache-Control": "no-store" } });

function validContinuation(token) {
  return typeof token === "string" && token.length > 0 && token.length <= MAX_CONTINUATION_LENGTH && !/[^ -~]/.test(token);
}

async function serve(request, env) {
  const url = new URL(request.url);
  if (url.pathname !== "/runs") return reply(404, "not found");
  if (request.method !== "GET") return reply(405, "method not allowed");
  let oidc;
  try {
    oidc = readOidcConfig(env);
  } catch (e) {
    console.log(`GET /runs misconfigured: ${e.message}`);
    return reply(503, "worker OIDC configuration incomplete");
  }
  const d = deps(env);
  const m = /^Bearer ([\w-]+\.[\w-]+\.[\w-]+)$/.exec(request.headers.get("Authorization") || "");
  if (!m) return reply(401, "unauthorized");
  try {
    await verifyGithubOidc(m[1], oidc, d);
  } catch (e) {
    console.log(`GET /runs refused: ${e.message}`);
    return reply(401, "unauthorized");
  }
  if (!env.VINTAGELOG_KV) return reply(503, "no KV namespace bound as VINTAGELOG_KV");
  const after = url.searchParams.get("after") || "";
  if (after && !RUN_ID_RE.test(after)) {
    return reply(400, "after must be a valid run id");
  }
  const continuation = url.searchParams.get("continuation") || undefined;
  if (continuation !== undefined && !validContinuation(continuation)) {
    return reply(400, "invalid continuation");
  }

  const kv = env.VINTAGELOG_KV;
  let page;
  try {
    page = await kv.list({ prefix: "run/", cursor: continuation, limit: KV_LIST_LIMIT });
  } catch {
    return reply(502, "could not list Worker runs");
  }
  const pageCursor = page.list_complete ? undefined : page.cursor;
  if (
    !Array.isArray(page.keys) ||
    page.keys.length > KV_LIST_LIMIT ||
    (!page.list_complete && (!validContinuation(pageCursor) || pageCursor === continuation))
  ) {
    return reply(502, "invalid KV list page");
  }

  const maxWireBytes = positiveNumber(d.maxWireBytes, MAX_WIRE_BYTES);
  const nowStr = iso(d.now());
  const runs = [];
  const unsupported = [];
  const unreadableRuns = [];
  const invalidKeys = [];
  let nextCursor = after || null;
  let hitLimit = false;
  let compact = false;
  let reads = 0;

  // The current KV page must be replayed if a response limit interrupts it.
  // Reserve the larger encoded continuation so both outcomes respect the wire limit.
  const longestCursor = [continuation, pageCursor].reduce((longest, candidate) =>
    (JSON.stringify(candidate)?.length ?? 0) > (JSON.stringify(longest)?.length ?? 0)
      ? candidate : longest,
  undefined);
  const encode = (cursor, token, more) =>
    JSON.stringify({
      worker: VERSION,
      now: compact ? undefined : nowStr,
      runs,
      unsupported,
      unreadable_runs: compact && unreadableRuns.length === 0 ? undefined : unreadableRuns,
      invalid_keys: invalidKeys.length === 0 ? undefined : invalidKeys,
      next_cursor: cursor,
      continuation: token,
      more,
    });
  // Keep the encoded size of every array item, so checking whether the body still fits costs
  // the size of the new item rather than re-encoding the whole body (which made a page of
  // large runs quadratic).
  const itemBytes = new Map([[runs, []], [unsupported, []], [unreadableRuns, []]]);
  const totalBytes = new Map([[runs, 0], [unsupported, 0], [unreadableRuns, 0]]);
  const put = (list, item) => {
    const n = utf8Bytes(JSON.stringify(item));
    list.push(item);
    itemBytes.get(list).push(n);
    totalBytes.set(list, totalBytes.get(list) + n);
  };
  const take = (list) => {
    list.pop();
    totalBytes.set(list, totalBytes.get(list) - itemBytes.get(list).pop());
  };
  const contentBytes = (list) => totalBytes.get(list) + Math.max(0, list.length - 1);
  const bodyBytes = (cursor, token, more) => {
    const showUnreadable = !(compact && unreadableRuns.length === 0);
    const skeleton = JSON.stringify({
      worker: VERSION,
      now: compact ? undefined : nowStr,
      runs: [],
      unsupported: [],
      unreadable_runs: showUnreadable ? [] : undefined,
      invalid_keys: invalidKeys.length === 0 ? undefined : invalidKeys,
      next_cursor: cursor,
      continuation: token,
      more,
    });
    return (
      utf8Bytes(skeleton) +
      contentBytes(runs) +
      contentBytes(unsupported) +
      (showUnreadable ? contentBytes(unreadableRuns) : 0)
    );
  };
  const fits = (id) => bodyBytes(id, longestCursor, false) <= maxWireBytes;

  for (const { name } of page.keys) {
    const id = name.slice(4);
    if (!RUN_ID_RE.test(id)) {
      // Never pulled, so report it once per response for the operator to remove.
      if (invalidKeys.length < MAX_INVALID_KEYS) {
        invalidKeys.push(name);
        if (!fits(nextCursor)) invalidKeys.pop();
      }
      continue;
    }
    if (id <= after) continue;
    if (reads >= MAX_READ_KEYS) {
      hitLimit = true;
      break;
    }
    reads += 1;

    let value;
    try {
      value = await kv.get(name);
    } catch {
      // A transient KV read failure is retried by the collector's pending-run logic.
      value = null;
    }
    if (value === null) {
      put(unreadableRuns, id);
      if (!fits(id)) {
        take(unreadableRuns);
        hitLimit = true;
        break;
      }
      nextCursor = id;
      continue;
    }

    let record;
    try {
      record = JSON.parse(value);
    } catch {
      record = null;
    }
    let descriptor;
    if (!isPlainObject(record) || record.run_id !== id) {
      descriptor = {
        run_id: id,
        started: null,
        finished: null,
        reason: "corrupt_json",
        bytes: utf8Bytes(value),
        limit_bytes: maxWireBytes,
        sources: [],
      };
    } else {
      put(runs, record);
      const encodedBytes = bodyBytes(id, longestCursor, false);
      if (encodedBytes <= maxWireBytes) {
        nextCursor = id;
        continue;
      }
      take(runs);
      if (nextCursor !== (after || null)) {
        hitLimit = true;
        break;
      }
      descriptor = {
        run_id: id,
        started: record.started || null,
        finished: record.finished || null,
        reason: "exceeds_wire_budget",
        bytes: encodedBytes,
        limit_bytes: maxWireBytes,
        sources: Array.isArray(record.sources)
          ? record.sources.map((source) => source?.source).filter((id) => typeof id === "string")
          : [],
      };
    }

    put(unsupported, descriptor);
    const wasCompact = compact;
    if (!fits(id)) {
      take(unsupported);
      put(unsupported, { run_id: id, reason: descriptor.reason });
      if (!fits(id)) compact = true;
    }
    if (!fits(id)) {
      take(unsupported);
      compact = wasCompact;
      hitLimit = true;
      break;
    }
    nextCursor = id;
  }

  const token = hitLimit ? continuation : pageCursor;
  const more = hitLimit || pageCursor !== undefined;
  const body = encode(nextCursor, token, more);
  if ((hitLimit && nextCursor === (after || null)) || utf8Bytes(body) > maxWireBytes) {
    // A budget too small for even one diagnostic cannot safely advance the scan.
    return new Response(null, { status: 503, headers: { "Cache-Control": "no-store" } });
  }
  return new Response(body, {
    headers: { "Content-Type": "application/json", "Cache-Control": "no-store" },
  });
}

export default {
  async scheduled(controller, env) {
    const rec = await collect(env, controller.cron, controller.scheduledTime);
    console.log(
      `run ${rec.run_id}: ${rec.sources.map((s) => `${s.source} ${s.http_status} ${s.error ?? "ok"}`).join(", ")}`,
    );
  },
  async fetch(request, env) {
    return serve(request, env);
  },
};
