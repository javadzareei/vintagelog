// Tests for worker/worker.js using Node's built-in test runner (no dependencies):
//     node --test worker/worker.test.mjs
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import worker, { DEFAULT_USER_AGENT, PACKAGE_VERSION, VERSION, fetchSource } from "./worker.js";

const FNG = "https://api.alternative.me/fng/?limit=10&format=json";
const TREASURY = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/avg_interest_rates?sort=-record_date&page[size]=20";
const JWKS = "https://token.actions.githubusercontent.com/.well-known/jwks";
const T0 = Date.parse("2026-11-06T00:00:00.250Z");

const TEST_REPO = "example-org/example-repo";
const TEST_OWNER_ID = "12345678";
const TEST_WORKFLOW_PREFIX = `${TEST_REPO}/.github/workflows/collect.yml@`;
const TEST_WORKFLOW_REF = `${TEST_WORKFLOW_PREFIX}refs/heads/main`;
const TEST_ALLOWED_ORIGINS = "https://api.alternative.me,https://api.fiscaldata.treasury.gov";
const TEST_AUDIENCE = "vintagelog-test";
const TEST_USER_AGENT = "vintagelog-test-worker/1";

class FakeKV {
  constructor() {
    this.data = new Map();
    this.opts = new Map();
  }
  async put(k, v, opts) {
    this.data.set(k, v);
    this.opts.set(k, opts);
  }
  async get(k) {
    return this.data.has(k) ? this.data.get(k) : null;
  }
  async list({ prefix, cursor, limit = 1000 }) {
    const keys = [...this.data.keys()].filter((k) => k.startsWith(prefix)).sort();
    const start = cursor ? Number(cursor) : 0;
    const page = keys.slice(start, start + limit).map((name) => ({ name }));
    const done = start + limit >= keys.length;
    return { keys: page, list_complete: done, cursor: done ? undefined : String(start + limit) };
  }
}

class FakeCache {
  constructor() {
    this.store = new Map();
  }
  _key(req) {
    return typeof req === "string" ? req : req.url;
  }
  async match(req) {
    const item = this.store.get(this._key(req));
    return item ? item.clone() : undefined;
  }
  async put(req, resp) {
    this.store.set(this._key(req), resp.clone());
  }
}

function makeEnv(
  answers,
  {
    kv = new FakeKV(),
    cache = new FakeCache(),
    jwks = null,
    sources = [
      ["altme_fng", FNG],
      ["treasury_avg_rates", TREASURY],
    ],
    extraEnv = {},
  } = {},
) {
  let t = T0;
  const calls = [];
  const callHeaders = [];
  const sleeps = [];
  let currentJwks = jwks;
  const fakeFetch = async (url, init = {}) => {
    calls.push(url);
    callHeaders.push(init.headers || {});
    if (url === JWKS) {
      const payload = typeof currentJwks === "function" ? currentJwks() : currentJwks;
      return Response.json(payload);
    }
    const queue = answers[url];
    const next = queue.length > 1 ? queue.shift() : queue[0];
    t += 1000;
    if (next instanceof Error) throw next;
    const [status, body, headers = {}] = next;
    return new Response(body, { status, headers });
  };
  const env = {
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify(sources),
    VINTAGELOG_ALLOWED_ORIGINS: TEST_ALLOWED_ORIGINS,
    OIDC_REPOSITORY: TEST_REPO,
    OIDC_REPOSITORY_OWNER_ID: TEST_OWNER_ID,
    OIDC_WORKFLOW_REFS: TEST_WORKFLOW_REF,
    OIDC_AUDIENCE: TEST_AUDIENCE,
    USER_AGENT: TEST_USER_AGENT,
    ...extraEnv,
    TEST_DEPS: {
      fetch: fakeFetch,
      sleep: async (ms) => {
        sleeps.push(ms);
        t += ms;
      },
      now: () => new Date(t),
      random: () => 0.5,
      cache,
    },
  };
  return {
    env,
    kv,
    cache,
    calls,
    callHeaders,
    sleeps,
    advanceMs: (ms) => {
      t += ms;
    },
    setJwks: (nextJwks) => {
      currentJwks = nextJwks;
    },
  };
}

const ok = (body) => [200, body, { Date: "Fri, 06 Nov 2026 00:00:01 GMT", "Content-Type": "application/json" }];

// --- Ported Worker tests (5 from reference) --------------------------------------------------

test("a cron run keeps both responses exactly, with their times, for 90 days", async () => {
  const fng = '{"name":"Fear and Greed Index","data":[{"value":"40"}]}';
  const ust = '{"data":[{"record_date":"2026-10-31","security_desc":"Treasury Bills","avg_interest_rate_amt":"4.250"}]}';
  const { env, kv, callHeaders } = makeEnv({ [FNG]: [ok(fng)], [TREASURY]: [ok(ust)] });
  await worker.scheduled({ cron: "0 0,12 * * *", scheduledTime: Date.parse("2026-11-06T00:00:00Z") }, env);
  const keys = [...kv.data.keys()];
  assert.equal(keys.length, 1);
  assert.match(keys[0], /^run\/20261106T000000Z-250000-[0-9a-f]{8}$/);
  assert.deepEqual(kv.opts.get(keys[0]), { expirationTtl: 90 * 86400 });
  const rec = JSON.parse(kv.data.get(keys[0]));
  assert.equal(rec.schema, 2);
  assert.equal(rec.worker, "vintagelog-worker-0.1.2");
  assert.equal(rec.cron, "0 0,12 * * *");
  assert.equal(rec.scheduled_time, "2026-11-06T00:00:00.000Z");
  assert.equal(rec.started, "2026-11-06T00:00:00.250Z");
  assert.deepEqual(rec.sources.map((s) => s.source), ["altme_fng", "treasury_avg_rates"]);
  assert.equal(callHeaders[0]["User-Agent"], TEST_USER_AGENT);
  for (const [s, body] of [
    [rec.sources[0], fng],
    [rec.sources[1], ust],
  ]) {
    assert.equal(s.http_status, 200);
    assert.equal(s.error, null);
    assert.equal(Buffer.from(s.body_b64, "base64").toString(), body);
    assert.equal(s.body_sha256, createHash("sha256").update(body).digest("hex"));
    assert.equal(s.bytes, Buffer.byteLength(body));
    assert.equal(s.server_date, "2026-11-06T00:00:01Z");
    assert.match(s.received_at, /^2026-11-06T00:00:0\d\.250Z$/);
    assert.equal(s.attempts.length, 1);
  }
});

test("429 is retried after Retry-After, 451 is not retried, network errors give up after 5 attempts", async () => {
  const { env, kv, sleeps } = makeEnv({
    [FNG]: [[429, "slow down", { "Retry-After": "2" }], ok("{}")],
    [TREASURY]: [[451, "unavailable for legal reasons"]],
  });
  await worker.scheduled({ cron: "0 0,12 * * *", scheduledTime: T0 }, env);
  const rec = JSON.parse([...kv.data.values()][0]);
  const [fng, ust] = rec.sources;
  assert.equal(fng.error, null);
  assert.deepEqual(fng.attempts.map((a) => a.status), [429, 200]);
  assert.equal(fng.attempts[1].waited_s, 2);
  assert.deepEqual(sleeps, [2000]);
  assert.equal(ust.http_status, 451);
  assert.equal(ust.error, "HTTP 451");
  assert.equal(ust.attempts.length, 1);
  assert.equal(ust.body_b64, null);

  const net = makeEnv({ [FNG]: [new TypeError("network down")], [TREASURY]: [ok("{}")] });
  await worker.scheduled({ cron: "0 0,12 * * *", scheduledTime: T0 }, net.env);
  const f = JSON.parse([...net.kv.data.values()][0]).sources[0];
  assert.equal(f.attempts.length, 5);
  assert.equal(f.http_status, null);
  assert.equal(f.error, "TypeError: network down");
  assert.deepEqual(net.sleeps, [3500, 6500, 12500, 24500]);
});

test("a missing KV binding fails the run loudly", async () => {
  const { env } = makeEnv({ [FNG]: [ok("{}")], [TREASURY]: [ok("{}")] });
  delete env.VINTAGELOG_KV;
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, env), /VINTAGELOG_KV/);
});

// --- GET /runs: GitHub OIDC auth and JWKS caching --------------------------------------------

const enc = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");

async function keyPair() {
  return crypto.subtle.generateKey(
    { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
    true,
    ["sign", "verify"],
  );
}

async function jwt(privateKey, overrides = {}, kid = "k1") {
  const now = Math.floor(T0 / 1000);
  const claims = {
    iss: "https://token.actions.githubusercontent.com",
    aud: TEST_AUDIENCE,
    iat: now - 10,
    nbf: now - 10,
    exp: now + 7200,
    repository: TEST_REPO,
    repository_owner_id: TEST_OWNER_ID,
    workflow_ref: `${TEST_WORKFLOW_PREFIX}refs/heads/main`,
    ...overrides,
  };
  const signing = `${enc({ alg: "RS256", typ: "JWT", kid })}.${enc(claims)}`;
  const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", privateKey, new TextEncoder().encode(signing));
  return `${signing}.${Buffer.from(sig).toString("base64url")}`;
}

async function servingEnv(extraEnv = {}) {
  const keys = await keyPair();
  const pub = await crypto.subtle.exportKey("jwk", keys.publicKey);
  const kv = new FakeKV();
  for (const id of ["20261105T000000Z", "20261105T120000Z", "20261106T000000Z"]) {
    await kv.put(`run/${id}`, JSON.stringify({ run_id: id, sources: [] }));
  }
  await kv.put("other/key", "{}");
  const ctx = makeEnv(
    {},
    {
      kv,
      jwks: { keys: [{ ...pub, kid: "k1", use: "sig", alg: "RS256" }] },
      extraEnv,
    },
  );
  return { ...ctx, keys, pub };
}

const get = (env, path, token, method = "GET") =>
  worker.fetch(
    new Request(`https://vintagelog-worker.example.workers.dev${path}`, {
      method,
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    }),
    env,
  );

test("GET /runs returns the runs after the cursor to the configured workflow", async () => {
  const { env, keys } = await servingEnv();
  const token = await jwt(keys.privateKey);
  let r = await get(env, "/runs", token);
  assert.equal(r.status, 200);
  let doc = await r.json();
  assert.deepEqual(doc.runs.map((x) => x.run_id), ["20261105T000000Z", "20261105T120000Z", "20261106T000000Z"]);
  assert.equal(doc.more, false);
  assert.equal(doc.worker, "vintagelog-worker-0.1.2");
  r = await get(env, "/runs?after=20261105T120000Z", token);
  doc = await r.json();
  assert.deepEqual(doc.runs.map((x) => x.run_id), ["20261106T000000Z"]);
  assert.equal((await get(env, "/runs?after=yesterday", token)).status, 400);
});

test("GET /runs refuses everything else", async () => {
  const { env, keys } = await servingEnv();
  const other = await keyPair();
  const cases = {
    "no token": null,
    "signed by another key": await jwt(other.privateKey),
    "unknown key id": await jwt(keys.privateKey, {}, "k9"),
    "another repository": await jwt(keys.privateKey, { repository: "someone/other-repo" }),
    "another owner id": await jwt(keys.privateKey, { repository_owner_id: "1" }),
    "another workflow": await jwt(keys.privateKey, {
      workflow_ref: `${TEST_REPO}/.github/workflows/ci.yml@refs/heads/main`,
    }),
    "another audience": await jwt(keys.privateKey, { aud: "sts.amazonaws.com" }),
    "another issuer": await jwt(keys.privateKey, { iss: "https://example.com" }),
    expired: await jwt(keys.privateKey, { exp: Math.floor(T0 / 1000) - 120 }),
  };
  for (const [name, token] of Object.entries(cases)) {
    const r = await get(env, "/runs", token);
    assert.equal(r.status, 401, name);
    assert.equal(await r.text(), "unauthorized\n", name);
  }
  const good = await jwt(keys.privateKey);
  assert.equal((await get(env, "/", good)).status, 404);
  assert.equal((await get(env, "/runs", good, "POST")).status, 405);
});

// --- Regression tests: JWKS caching (Cache API, TTL, unknown kid refetch) & env config -------

test("caches GitHub JWKS within TTL and refetches after TTL expires", async () => {
  const { env, keys, calls, advanceMs } = await servingEnv({ JWKS_TTL_S: "60" });
  const token = await jwt(keys.privateKey);

  // First request fetches JWKS from upstream and caches it
  assert.equal((await get(env, "/runs", token)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 1);

  // Second request within 60s TTL hits Cache API without fetching JWKS again
  advanceMs(30 * 1000);
  assert.equal((await get(env, "/runs", token)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 1);

  // Request after 60s TTL expires triggers a fresh JWKS fetch
  advanceMs(31 * 1000);
  assert.equal((await get(env, "/runs", token)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 2);
});

test("refetches JWKS on unknown kid to handle key rotation seamlessly", async () => {
  const { env, keys, pub, calls, setJwks } = await servingEnv({ JWKS_TTL_S: "3600" });
  const token1 = await jwt(keys.privateKey, {}, "k1");

  // Populate cache with k1
  assert.equal((await get(env, "/runs", token1)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 1);

  // Rotate to a brand new signing key k2 at GitHub
  const rotated = await keyPair();
  const rotatedPub = await crypto.subtle.exportKey("jwk", rotated.publicKey);
  setJwks({
    keys: [
      { ...pub, kid: "k1", use: "sig", alg: "RS256" },
      { ...rotatedPub, kid: "k2", use: "sig", alg: "RS256" },
    ],
  });

  // Token signed with k2 triggers a cache refresh and succeeds
  const token2 = await jwt(rotated.privateKey, {}, "k2");
  assert.equal((await get(env, "/runs", token2)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 2);

  // Subsequent request with k2 uses the refreshed cache without fetching again
  assert.equal((await get(env, "/runs", token2)).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, 2);
});

test("fails closed with 503 when OIDC environment variables are missing", async () => {
  const { env, keys } = await servingEnv();
  delete env.OIDC_REPOSITORY;
  const token = await jwt(keys.privateKey);
  const r = await get(env, "/runs", token);
  assert.equal(r.status, 503);
});

// --- VL-02A regression tests: subsecond receipt precision & collision-resistant run IDs ------

test("preserves subsecond receipt timestamps and avoids overwriting same-instant KV runs", async () => {
  const kv = new FakeKV();
  const body1 = '{"data":[{"value":"40"}]}';
  const body2 = '{"data":[{"value":"41"}]}';
  const tFixed = Date.parse("2026-01-02T12:00:00.900Z");

  const makeFixedEnv = (body) => ({
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify([["altme_fng", FNG]]),
    VINTAGELOG_ALLOWED_ORIGINS: TEST_ALLOWED_ORIGINS,
    OIDC_REPOSITORY: TEST_REPO,
    OIDC_REPOSITORY_OWNER_ID: TEST_OWNER_ID,
    OIDC_WORKFLOW_REFS: TEST_WORKFLOW_REF,
    OIDC_AUDIENCE: TEST_AUDIENCE,
    USER_AGENT: TEST_USER_AGENT,
    TEST_DEPS: {
      fetch: async () => new Response(body, { status: 200, headers: { "Content-Type": "application/json" } }),
      sleep: async () => {},
      now: () => new Date(tFixed),
      random: () => 0.5,
      cache: new FakeCache(),
    },
  });

  await worker.scheduled({ cron: "0 * * * *", scheduledTime: tFixed }, makeFixedEnv(body1));
  await worker.scheduled({ cron: "0 * * * *", scheduledTime: tFixed }, makeFixedEnv(body2));

  const keys = [...kv.data.keys()].sort();
  assert.equal(keys.length, 2, "two runs at the same millisecond must not overwrite each other");
  const recs = keys.map((k) => JSON.parse(kv.data.get(k)));
  assert.notEqual(recs[0].run_id, recs[1].run_id);
  for (const rec of recs) {
    assert.equal(rec.started, "2026-01-02T12:00:00.900Z");
    assert.equal(rec.sources[0].received_at, "2026-01-02T12:00:00.900Z");
  }
  const bodies = recs.map((r) => Buffer.from(r.sources[0].body_b64, "base64").toString()).sort();
  assert.deepEqual(bodies, [body1, body2]);

  // GET /runs accepts collision-resistant run IDs in ?after=...
  const { env: serveEnv, keys: oidcKeys } = await servingEnv();
  serveEnv.VINTAGELOG_KV = kv;
  const token = await jwt(oidcKeys.privateKey);
  const res = await get(serveEnv, `/runs?after=${recs[0].run_id}`, token);
  assert.equal(res.status, 200);
  const doc = await res.json();
  assert.deepEqual(doc.runs.map((r) => r.run_id), [recs[1].run_id]);
});

// --- VL-02B regression tests: pagination, body retries, and OIDC/egress security ------------

test("paginates GET /runs by encoded byte budget and reports single oversized run as unsupported", async () => {
  const kv = new FakeKV();
  const body6MiB = `{"data":[{"value":"${"x".repeat(6 * 1024 * 1024 - 23)}"}]}`;
  assert.equal(Buffer.byteLength(body6MiB), 6 * 1024 * 1024);

  const tLarge = Date.parse("2026-11-06T00:00:00.000Z");
  const tSmall = Date.parse("2026-11-06T01:00:00.000Z");
  const makeFixed = (body, ts) => ({
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify([["altme_fng", FNG]]),
    VINTAGELOG_ALLOWED_ORIGINS: TEST_ALLOWED_ORIGINS,
    OIDC_REPOSITORY: TEST_REPO,
    OIDC_REPOSITORY_OWNER_ID: TEST_OWNER_ID,
    OIDC_WORKFLOW_REFS: TEST_WORKFLOW_REF,
    OIDC_AUDIENCE: TEST_AUDIENCE,
    USER_AGENT: TEST_USER_AGENT,
    TEST_DEPS: {
      fetch: async () => new Response(body, { status: 200, headers: { "Content-Type": "application/json" } }),
      sleep: async () => {},
      now: () => new Date(ts),
      random: () => 0.5,
      cache: new FakeCache(),
    },
  });

  const mixed = makeFixed(body6MiB, tLarge);
  mixed.VINTAGELOG_SOURCES = JSON.stringify([["altme_fng", FNG], ["small", FNG + "&small=1"]]);
  mixed.TEST_DEPS.fetch = async url => new Response(String(url).endsWith("&small=1") ? "healthy" : body6MiB);
  await worker.scheduled({ cron: "0 * * * *", scheduledTime: tLarge }, mixed);
  await worker.scheduled({ cron: "0 * * * *", scheduledTime: tSmall }, makeFixed('{"data":[{"value":"50"}]}', tSmall));

  const keys = [...kv.data.keys()].sort();
  assert.equal(keys.length, 2);
  const largeRec = JSON.parse(kv.data.get(keys[0]));
  const smallRec = JSON.parse(kv.data.get(keys[1]));

  const { env: serveEnv, keys: oidcKeys } = await servingEnv();
  serveEnv.VINTAGELOG_KV = kv;
  const token = await jwt(oidcKeys.privateKey);

  const delivered = await (await get(serveEnv, "/runs", token)).json();
  assert.deepEqual(delivered.unsupported, []);
  const [big, small] = delivered.runs[0].sources;
  assert.equal(big.error, "response too large to deliver");
  assert.equal(big.body_b64, null);
  assert.equal(small.error, null);
  assert.equal(Buffer.from(small.body_b64, "base64").toString(), "healthy");

  // Older records already stored over budget must still be reported as unsupported.
  largeRec.sources.pop();
  largeRec.sources[0].body_b64 = Buffer.from(body6MiB).toString("base64");
  await kv.put(keys[0], JSON.stringify(largeRec));
  const r1 = await get(serveEnv, "/runs", token);
  assert.equal(r1.status, 200);
  const doc1 = await r1.json();
  assert.equal(doc1.unsupported.length, 1);
  assert.equal(doc1.unsupported[0].run_id, largeRec.run_id);
  assert.equal(doc1.unsupported[0].reason, "exceeds_wire_budget");
  assert.equal(doc1.unsupported[0].limit_bytes, 8 * 1024 * 1024);
  assert.ok(doc1.unsupported[0].bytes > 8 * 1024 * 1024);
  assert.deepEqual(doc1.unsupported[0].sources, ["altme_fng"]);
  assert.deepEqual(doc1.runs.map((r) => r.run_id), [smallRec.run_id]);
  assert.equal(doc1.more, false);
  assert.equal(doc1.next_cursor, smallRec.run_id);

  // Encoded size pagination across multiple normal runs when a tight wire budget splits them
  const kvMulti = new FakeKV();
  const rA = { run_id: "20261106T010000Z-000000-00000001", sources: [{ source: "s", pad: "a".repeat(400) }] };
  const rB = { run_id: "20261106T020000Z-000000-00000002", sources: [{ source: "s", pad: "b".repeat(400) }] };
  await kvMulti.put(`run/${rA.run_id}`, JSON.stringify(rA));
  await kvMulti.put(`run/${rB.run_id}`, JSON.stringify(rB));
  serveEnv.VINTAGELOG_KV = kvMulti;
  serveEnv.TEST_DEPS.maxWireBytes = 750;
  const page1 = await (await get(serveEnv, "/runs", token)).json();
  assert.deepEqual(page1.runs.map((r) => r.run_id), [rA.run_id]);
  assert.equal(page1.more, true);
  assert.equal(page1.next_cursor, rA.run_id);
  const page2 = await (await get(serveEnv, `/runs?after=${page1.next_cursor}`, token)).json();
  assert.deepEqual(page2.runs.map((r) => r.run_id), [rB.run_id]);
  assert.equal(page2.more, false);
});

test("GET /runs reports listed KV keys whose values are temporarily unreadable", async () => {
  const { env, keys } = await servingEnv();
  const kv = new FakeKV();
  const idA = "20261106T120000Z-000000-00000001";
  const idB = "20261106T120005Z-000000-00000002";
  await kv.put(`run/${idA}`, null); // listed in KV.list(), but KV.get() returns null (eventual consistency)
  await kv.put(`run/${idB}`, JSON.stringify({ run_id: idB, sources: [] }));
  env.VINTAGELOG_KV = kv;
  const token = await jwt(keys.privateKey);
  const res = await get(env, "/runs", token);
  assert.equal(res.status, 200);
  const doc = await res.json();
  assert.deepEqual(doc.runs.map((r) => r.run_id), [idB]);
  assert.deepEqual(doc.unreadable_runs, [idA]);
});

test("retries rejected arrayBuffer() body reads after HTTP 200 while keeping 403/451 terminal", async () => {
  let attemptCount = 0;
  const okBody = '{"data":[{"value":"42"}]}';
  const kv = new FakeKV();
  const sleeps = [];
  const env = {
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify([
      ["altme_fng", FNG],
      ["treasury_avg_rates", TREASURY],
    ]),
    VINTAGELOG_ALLOWED_ORIGINS: TEST_ALLOWED_ORIGINS,
    OIDC_REPOSITORY: TEST_REPO,
    OIDC_REPOSITORY_OWNER_ID: TEST_OWNER_ID,
    OIDC_WORKFLOW_REFS: TEST_WORKFLOW_REF,
    TEST_DEPS: {
      fetch: async (url) => {
        if (url === FNG) {
          attemptCount += 1;
          if (attemptCount === 1) {
            return {
              status: 200,
              type: "default",
              headers: new Headers(),
              arrayBuffer: async () => {
                throw new TypeError("stream reset");
              },
            };
          }
          return new Response(okBody, { status: 200, headers: { "Content-Type": "application/json" } });
        }
        return new Response("forbidden", { status: 403 });
      },
      sleep: async (ms) => sleeps.push(ms),
      now: () => new Date(T0),
      random: () => 0.5,
      cache: new FakeCache(),
    },
  };
  await worker.scheduled({ cron: "0 * * * *", scheduledTime: T0 }, env);
  const rec = JSON.parse([...kv.data.values()][0]);
  const [fng, ust] = rec.sources;
  assert.equal(fng.http_status, 200);
  assert.equal(fng.error, null);
  assert.equal(fng.attempts.length, 2);
  assert.equal(fng.attempts[0].status, 200);
  assert.equal(fng.attempts[0].error, "TypeError: stream reset");
  assert.equal(sleeps.length, 1);
  assert.equal(ust.http_status, 403);
  assert.equal(ust.attempts.length, 1);
});

test("enforces finite NumericDates, rejects malformed nbf/iat, enforces max token age, and requires RS256-eligible JWKs", async () => {
  const { env, keys, pub, setJwks } = await servingEnv({ OIDC_MAX_TOKEN_AGE_S: "300" });
  const nowSec = Math.floor(T0 / 1000);

  const badTokens = {
    "malformed nbf string": await jwt(keys.privateKey, { nbf: "soon" }),
    "malformed nbf null": await jwt(keys.privateKey, { nbf: null }),
    "malformed nbf bool": await jwt(keys.privateKey, { nbf: true }),
    "future nbf": await jwt(keys.privateKey, { nbf: nowSec + 120 }),
    "malformed iat": await jwt(keys.privateKey, { iat: "yesterday" }),
    "future iat": await jwt(keys.privateKey, { iat: nowSec + 120 }),
    "missing iat when max age configured": await jwt(keys.privateKey, { iat: undefined }),
    "expired token beyond max age": await jwt(keys.privateKey, { iat: nowSec - 500 }),
  };
  for (const [name, tok] of Object.entries(badTokens)) {
    const r = await get(env, "/runs", tok);
    assert.equal(r.status, 401, name);
  }
  const goodTok = await jwt(keys.privateKey, { iat: nowSec - 10, nbf: nowSec + 30 });
  assert.equal((await get(env, "/runs", goodTok)).status, 200);

  // JWK ineligible for RS256 (use: "enc" or alg: "PS256" or key_ops without "verify") must be rejected
  for (const badJwk of [
    { ...pub, kid: "k_bad", use: "enc", alg: "RS256" },
    { ...pub, kid: "k_bad", use: "sig", alg: "PS256" },
    { ...pub, kid: "k_bad", use: "sig", alg: "RS256", key_ops: ["encrypt"] },
  ]) {
    const tBad = await jwt(keys.privateKey, {}, "k_bad");
    const isolated = await servingEnv();
    isolated.setJwks({ keys: [badJwk] });
    assert.equal((await get(isolated.env, "/runs", tBad)).status, 401);
  }
});

test("enforces exact OIDC_WORKFLOW_REFS, optional repository_id, and job_workflow_ref", async () => {
  const { env, keys } = await servingEnv({
    OIDC_REPOSITORY_ID: "987654",
    OIDC_JOB_WORKFLOW_REFS: `${TEST_REPO}/.github/workflows/reusable.yml@refs/tags/v1`,
  });

  // Prefix configuration must fail closed with 503
  const prefixEnv = { ...env, OIDC_WORKFLOW_REFS: TEST_WORKFLOW_PREFIX };
  assert.equal((await get(prefixEnv, "/runs", await jwt(keys.privateKey))).status, 503);

  // Unprotected branch, wrong repository_id, or wrong job_workflow_ref -> 401
  assert.equal(
    (
      await get(
        env,
        "/runs",
        await jwt(keys.privateKey, {
          workflow_ref: `${TEST_WORKFLOW_PREFIX}refs/heads/feature`,
          repository_id: "987654",
          job_workflow_ref: `${TEST_REPO}/.github/workflows/reusable.yml@refs/tags/v1`,
        }),
      )
    ).status,
    401,
  );
  assert.equal(
    (
      await get(
        env,
        "/runs",
        await jwt(keys.privateKey, {
          repository_id: "111111",
          job_workflow_ref: `${TEST_REPO}/.github/workflows/reusable.yml@refs/tags/v1`,
        }),
      )
    ).status,
    401,
  );
  assert.equal(
    (
      await get(
        env,
        "/runs",
        await jwt(keys.privateKey, {
          repository_id: "987654",
          job_workflow_ref: `${TEST_REPO}/.github/workflows/reusable.yml@refs/heads/main`,
        }),
      )
    ).status,
    401,
  );

  // Exact match across all claims -> 200
  const valid = await jwt(keys.privateKey, {
    repository_id: 987654,
    job_workflow_ref: `${TEST_REPO}/.github/workflows/reusable.yml@refs/tags/v1`,
  });
  assert.equal((await get(env, "/runs", valid)).status, 200);
});

test("pins JWKS to issuer origin, rejects invalid/redirected JWKS before caching, and rate-limits unknown-kid refreshes", async () => {
  // Invalid issuer fails closed with 503
  const { env: badIssuerEnv, keys } = await servingEnv({ OIDC_ISSUER: "http://token.actions.githubusercontent.com" });
  assert.equal((await get(badIssuerEnv, "/runs", await jwt(keys.privateKey))).status, 503);

  // Redirected or invalid JWKS is rejected and NOT cached
  const { env, cache, keys: k1, pub, calls, setJwks, advanceMs } = await servingEnv({ JWKS_TTL_S: "3600" });
  const origFetch = env.TEST_DEPS.fetch;
  let jwksRespOverride = null;
  env.TEST_DEPS.fetch = async (url, init) => {
    if (url === JWKS && jwksRespOverride) {
      calls.push(url);
      return jwksRespOverride();
    }
    return origFetch(url, init);
  };
  jwksRespOverride = () => new Response(null, { status: 302, headers: { Location: "https://evil.example/jwks" } });
  assert.equal((await get(env, "/runs", await jwt(k1.privateKey))).status, 401);
  assert.equal(cache.store.size, 0);

  jwksRespOverride = () => Response.json({ keys: [] });
  assert.equal((await get(env, "/runs", await jwt(k1.privateKey))).status, 401);
  assert.equal(cache.store.size, 0);

  // Restore valid JWKS -> caches cleanly
  jwksRespOverride = null;
  assert.equal((await get(env, "/runs", await jwt(k1.privateKey, {}, "k1"))).status, 200);
  const callsAfterWarm = calls.filter((u) => u === JWKS).length;

  // First unknown kid triggers forced refresh (within allowed rate limit)
  const k2 = await keyPair();
  const k2Pub = await crypto.subtle.exportKey("jwk", k2.publicKey);
  setJwks({
    keys: [
      { ...pub, kid: "k1", use: "sig", alg: "RS256" },
      { ...k2Pub, kid: "k2", use: "sig", alg: "RS256" },
    ],
  });
  assert.equal((await get(env, "/runs", await jwt(k2.privateKey, {}, "k2"))).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, callsAfterWarm + 1);

  // Immediate unknown kid flood must be rate-limited (no extra outbound JWKS fetch within 60s)
  assert.equal((await get(env, "/runs", await jwt(k2.privateKey, {}, "evil-kid"))).status, 401);
  assert.equal(calls.filter((u) => u === JWKS).length, callsAfterWarm + 1);

  // After 61s cooldown, forced refresh for a newly rotated k3 succeeds
  advanceMs(61 * 1000);
  const k3 = await keyPair();
  const k3Pub = await crypto.subtle.exportKey("jwk", k3.publicKey);
  setJwks({
    keys: [
      { ...pub, kid: "k1", use: "sig", alg: "RS256" },
      { ...k2Pub, kid: "k2", use: "sig", alg: "RS256" },
      { ...k3Pub, kid: "k3", use: "sig", alg: "RS256" },
    ],
  });
  assert.equal((await get(env, "/runs", await jwt(k3.privateKey, {}, "k3"))).status, 200);
  assert.equal(calls.filter((u) => u === JWKS).length, callsAfterWarm + 2);
});

test("rejects unallowed source origins, credentials in URLs, private hosts, and source redirects", async () => {
  const baseEnv = makeEnv({ [FNG]: [ok("{}")] }).env;

  const missingOrigins = { ...baseEnv };
  delete missingOrigins.VINTAGELOG_ALLOWED_ORIGINS;
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, missingOrigins), /VINTAGELOG_ALLOWED_ORIGINS/);

  const unallowedOrigin = {
    ...baseEnv,
    VINTAGELOG_SOURCES: JSON.stringify([["evil", "https://evil.example/data"]]),
  };
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, unallowedOrigin), /VINTAGELOG_ALLOWED_ORIGINS/);

  const credsInUrl = {
    ...baseEnv,
    VINTAGELOG_SOURCES: JSON.stringify([["altme_fng", "https://user:pass@api.alternative.me/fng/"]]),
  };
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, credsInUrl), /credentials/);

  const privateHost = {
    ...baseEnv,
    VINTAGELOG_ALLOWED_ORIGINS: "https://127.0.0.1",
  };
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, privateHost), /disallowed host/);

  // Redirect responses (302) on source fetch are refused and never retried
  const seenInits = [];
  const kv = new FakeKV();
  const redirectEnv = {
    ...baseEnv,
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify([["altme_fng", FNG]]),
    TEST_DEPS: {
      fetch: async (_url, init) => {
        seenInits.push(init);
        return new Response(null, { status: 302, headers: { Location: "https://evil.example/bounce" } });
      },
      sleep: async () => {},
      now: () => new Date(T0),
      random: () => 0.5,
      cache: new FakeCache(),
    },
  };
  await worker.scheduled({ cron: "x", scheduledTime: T0 }, redirectEnv);
  assert.equal(seenInits.length, 1);
  assert.equal(seenInits[0].redirect, "manual");
  const rec = JSON.parse([...kv.data.values()][0]);
  assert.equal(rec.sources[0].http_status, 302);
  assert.match(rec.sources[0].error, /redirect refused/);
  assert.equal(rec.sources[0].attempts.length, 1);
});

test("a 304 reports not modified without retrying", async () => {
  const kv = new FakeKV();
  const { env } = makeEnv({ [FNG]: [[304, null]] }, { kv, sources: [["altme_fng", FNG]] });
  await worker.scheduled({ cron: "x", scheduledTime: T0 }, env);
  const [source] = JSON.parse([...kv.data.values()][0]).sources;
  assert.equal(source.http_status, 304);
  assert.equal(source.error, "HTTP 304 (not modified)");
  assert.equal(source.attempts.length, 1);
});

test("worker version matches Python package and worker/package.json", () => {
  const here = dirname(fileURLToPath(import.meta.url));
  const pkgJson = JSON.parse(readFileSync(resolve(here, "package.json"), "utf8"));
  assert.equal(pkgJson.version, PACKAGE_VERSION);
  assert.equal(VERSION, `vintagelog-worker-${PACKAGE_VERSION}`);
  assert.ok(DEFAULT_USER_AGENT.startsWith(`vintagelog-worker/${PACKAGE_VERSION} `));

  const initPath = resolve(here, "..", "vintagelog", "__init__.py");
  if (existsSync(initPath)) {
    const pyInit = readFileSync(initPath, "utf8");
    const match = pyInit.match(/^__version__\s*=\s*"([^"]+)"/m);
    assert.ok(match, "__version__ not found in vintagelog/__init__.py");
    assert.equal(PACKAGE_VERSION, match[1]);
  }
});

// --- VL-04 outsider-review (AG-VL-1) Worker regression tests --------------------------------

test("VL-AG-01: rejects unsafe source ids in VINTAGELOG_SOURCES", async () => {
  for (const badId of ["../../escaped", "a/b", ".", "..", "bad id", ""]) {
    const { env } = makeEnv(
      { [FNG]: [ok("{}")] },
      { sources: [[badId, FNG]] },
    );
    await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, env), /invalid source id/);
  }
});

test("VL-AG-04: allows public fc*/fd* domains and blocks localhost. and fe80::/10 IPv6 bypasses", async () => {
  // Public domains starting with "fd" / "fc" must be allowed
  const fdicUrl = "https://fdic.gov/api/data";
  const fcUrl = "https://fc.example.com/v1";
  const okCtx = makeEnv(
    { [fdicUrl]: [ok('{"ok":1}')], [fcUrl]: [ok('{"ok":2}')] },
    {
      sources: [
        ["fdic_src", fdicUrl],
        ["fc_src", fcUrl],
      ],
      extraEnv: { VINTAGELOG_ALLOWED_ORIGINS: "https://fdic.gov,https://fc.example.com" },
    },
  );
  await worker.scheduled({ cron: "x", scheduledTime: T0 }, okCtx.env);
  assert.deepEqual(okCtx.calls, [fdicUrl, fcUrl]);

  // Trailing-dot localhost and IPv6 link-local (fe80::/10) / ULA (fc00::/7) must be blocked
  for (const badOrigin of [
    "https://localhost.",
    "https://sub.localhost.",
    "https://[fe9f::1]",
    "https://[febf::1]",
    "https://[fc00::1]",
    "https://[fd12::1]",
    // Numeric IPv4 forms, IPv4 embedded in IPv6, and other reserved ranges
    "https://2130706433",
    "https://0x7f.1",
    "https://0177.0.0.1",
    "https://[::7f00:1]",
    "https://[::ffff:a9fe:a9fe]",
    "https://[64:ff9b::a9fe:a9fe]",
    "https://[2002:c0a8:101::]",
    "https://[ff02::1]",
    "https://224.0.0.1",
    "https://198.18.0.1",
    "https://192.0.0.8",
  ]) {
    const { env } = makeEnv(
      {},
      {
        sources: [["s1", `${badOrigin}/secret`]],
        extraEnv: { VINTAGELOG_ALLOWED_ORIGINS: badOrigin },
      },
    );
    await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, env), /disallowed host/);
  }
});

test("VL-AG-05: corrupt KV JSON does not break GET /runs and allows subsequent valid runs to drain", async () => {
  const ctx = await servingEnv();
  ctx.kv.data.clear();
  await ctx.kv.put("run/20261106T110000Z-000000-11111111", "{truncated");
  await ctx.kv.put("run/20261106T113000Z-000000-22222222", "123");
  await ctx.kv.put(
    "run/20261106T120000Z-000000-33333333",
    JSON.stringify({ run_id: "20261106T120000Z-000000-33333333", sources: [] }),
  );
  const tok = await jwt(ctx.keys.privateKey);
  const resp = await get(ctx.env, "/runs", tok);
  assert.equal(resp.status, 200);
  const doc = await resp.json();
  assert.deepEqual(
    doc.unsupported.map((u) => [u.run_id, u.reason]),
    [
      ["20261106T110000Z-000000-11111111", "corrupt_json"],
      ["20261106T113000Z-000000-22222222", "corrupt_json"],
    ],
  );
  assert.deepEqual(
    doc.runs.map((r) => r.run_id),
    ["20261106T120000Z-000000-33333333"],
  );
  assert.equal(doc.next_cursor, "20261106T120000Z-000000-33333333");
  assert.equal(doc.more, false);
});

test("VL-AG-06: GET /runs strictly obeys maxWireBytes on final page (more:false) and trailing unreadable keys", async () => {
  const ctx = await servingEnv();
  ctx.kv.data.clear();
  const runId = "20261106T120000Z-000000-11111111";
  const rec = { run_id: runId, sources: [] };
  await ctx.kv.put(`run/${runId}`, JSON.stringify(rec));

  // Measure the exact byte length of the 1-run final response (with more: false)
  const tok = await jwt(ctx.keys.privateKey);
  const probeResp = await get(ctx.env, "/runs", tok);
  const probeText = await probeResp.text();
  const exactBytes = Buffer.byteLength(probeText, "utf8");

  // Budget = exactBytes - 1 (previously fit with more:true and overflowed by 1 byte on more:false)
  ctx.env.TEST_DEPS.maxWireBytes = exactBytes - 1;
  const tightResp = await get(ctx.env, "/runs", tok);
  const tightText = await tightResp.text();
  const tightDoc = JSON.parse(tightText);
  assert.equal(tightDoc.runs.length, 0);
  assert.equal(tightDoc.unsupported.length, 1);
  assert.equal(tightDoc.unsupported[0].reason, "exceeds_wire_budget");

  // Budget = exactBytes: fits the 1 run cleanly without exceeding budget
  ctx.env.TEST_DEPS.maxWireBytes = exactBytes;
  const exactResp = await get(ctx.env, "/runs", tok);
  const exactText = await exactResp.text();
  assert.ok(Buffer.byteLength(exactText, "utf8") <= exactBytes);
  assert.equal(JSON.parse(exactText).runs.length, 1);

  // Trailing unreadable (null) keys must also respect maxWireBytes
  const unreadableIds = [
    "20261106T130000Z-000000-aaaaaaaa",
    "20261106T140000Z-000000-bbbbbbbb",
    "20261106T150000Z-000000-cccccccc",
  ];
  const origList = ctx.kv.list.bind(ctx.kv);
  ctx.kv.list = async ({ prefix, cursor }) => {
    const base = await origList({ prefix, cursor });
    if (!cursor) {
      return {
        keys: [
          ...base.keys,
          ...unreadableIds.map((id) => ({ name: `run/${id}` })),
        ],
        list_complete: true,
        cursor: undefined,
      };
    }
    return base;
  };
  const budgetWithRoom = exactBytes + 5;
  ctx.env.TEST_DEPS.maxWireBytes = budgetWithRoom;
  const unreadResp = await get(ctx.env, "/runs", tok);
  const unreadText = await unreadResp.text();
  const unreadDoc = JSON.parse(unreadText);
  assert.ok(
    Buffer.byteLength(unreadText, "utf8") <= budgetWithRoom,
    `response ${Buffer.byteLength(unreadText, "utf8")} exceeded budget ${budgetWithRoom}`,
  );
  assert.equal(unreadDoc.more, true);
  assert.equal(unreadDoc.unreadable_runs.length, 0);
});

test("VL-AG-24: enforces integer KEEP_S >= 60, rejects duplicate source ids, and merges headers case-insensitively", async () => {
  // Invalid KEEP_S values must throw instead of passing invalid TTL or silently falling back
  for (const badKeep of ["1.5", "59", "0", "-10", "not-a-number"]) {
    const { env } = makeEnv({ [FNG]: [ok("{}")] }, { sources: [["altme_fng", FNG]], extraEnv: { KEEP_S: badKeep } });
    await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, env), /KEEP_S/);
  }
  const okKeep = makeEnv({ [FNG]: [ok("{}")] }, { sources: [["altme_fng", FNG]], extraEnv: { KEEP_S: "120" } });
  await worker.scheduled({ cron: "x", scheduledTime: T0 }, okKeep.env);
  assert.deepEqual([...okKeep.kv.opts.values()][0], { expirationTtl: 120 });

  // Duplicate source IDs must be rejected
  const dupCtx = makeEnv(
    { [FNG]: [ok("{}")] },
    {
      sources: [
        ["dup", FNG],
        ["dup", FNG],
      ],
    },
  );
  await assert.rejects(worker.scheduled({ cron: "x", scheduledTime: T0 }, dupCtx.env), /duplicate source id/);

  // Case-insensitive header merge replaces default Accept without duplicating it
  const hdrCtx = makeEnv(
    { [FNG]: [ok("{}")] },
    {
      sources: [{ id: "altme_fng", url: FNG, headers: { accept: "text/plain" } }],
    },
  );
  await worker.scheduled({ cron: "x", scheduledTime: T0 }, hdrCtx.env);
  const sent = hdrCtx.callHeaders[0];
  const keys = Object.keys(sent).map((k) => k.toLowerCase());
  assert.equal(keys.filter((k) => k === "accept").length, 1);
  assert.equal(new Headers(sent).get("accept"), "text/plain");
});



test("scans one bounded KV page and advances across an unreadable boundary", async () => {
  const { env, kv, keys } = await servingEnv();
  kv.data.clear();
  const id = (index) => `20261106T120000Z-000000-${index.toString(16).padStart(8, "0")}`;
  for (let index = 0; index < 1200; index++) {
    await kv.put(`run/${id(index)}`, index === 31 ? null : JSON.stringify({ run_id: id(index), sources: [] }));
  }
  const listCalls = [];
  let gets = 0;
  const list = kv.list.bind(kv);
  const read = kv.get.bind(kv);
  kv.list = (options) => {
    listCalls.push(options);
    return list(options);
  };
  kv.get = (key) => {
    gets++;
    return read(key);
  };
  const token = await jwt(keys.privateKey);
  const page = await (await get(env, "/runs", token)).json();
  assert.equal(listCalls.length, 1);
  assert.equal(listCalls[0].limit, 1000);
  assert.equal(gets, 32);
  assert.equal(page.more, true);
  assert.equal(page.next_cursor, id(31));
  assert.equal(page.continuation, undefined);
  assert.deepEqual(page.unreadable_runs, [id(31)]);
  assert.deepEqual(page.unsupported, []);

  const query = new URLSearchParams({ after: page.next_cursor });
  if (page.continuation !== undefined) query.set("continuation", page.continuation);
  const next = await (await get(env, `/runs?${query}`, token)).json();
  assert.equal(listCalls.length, 2);
  assert.equal(listCalls[1].cursor, page.continuation);
  assert.equal(gets, 64);
  assert.equal(next.runs[0].run_id, id(32));
});

test("rechecks the final envelope after compacting oversized metadata", async () => {
  const { env, kv, keys } = await servingEnv();
  kv.data.clear();
  const runId = "20261106T120000Z-000000-11111111";
  await kv.put(`run/${runId}`, JSON.stringify({
    run_id: runId, started: "t".repeat(10000), sources: [{ source: "x".repeat(10000) }],
  }));
  const token = await jwt(keys.privateKey);
  env.TEST_DEPS.maxWireBytes = 220;
  const response = await get(env, "/runs", token);
  const body = await response.text();
  assert.equal(response.status, 200);
  assert.ok(Buffer.byteLength(body, "utf8") <= 220);
  assert.deepEqual(JSON.parse(body).unsupported, [{ run_id: runId, reason: "exceeds_wire_budget" }]);

  env.TEST_DEPS.maxWireBytes = 40;
  const tooSmall = await get(env, "/runs", token);
  assert.equal(tooSmall.status, 503);
  assert.equal(await tooSmall.text(), "");
});

test("VL-07: drains >3,200 retained KV runs within 100 pages while capping kv.get() reads at 32 per response", async () => {
  const { env, kv, keys } = await servingEnv();
  kv.data.clear();
  const totalRuns = 3250;
  const id = (index) => `20261106T120000Z-000000-${index.toString(16).padStart(8, "0")}`;
  for (let index = 0; index < totalRuns; index++) {
    await kv.put(`run/${id(index)}`, JSON.stringify({ run_id: id(index), sources: [] }));
  }
  const listCalls = [];
  let pageGets = 0;
  let totalGets = 0;
  const origList = kv.list.bind(kv);
  const origGet = kv.get.bind(kv);
  kv.list = (options) => {
    listCalls.push(options);
    return origList(options);
  };
  kv.get = (key) => {
    pageGets += 1;
    totalGets += 1;
    return origGet(key);
  };

  const token = await jwt(keys.privateKey);
  const drain = async (afterId) => {
    const collected = [];
    const seenStates = new Set([`${afterId || ""}|`]);
    let cursor = afterId;
    let continuation = undefined;
    let pages = 0;
    const perPageGets = [];
    while (true) {
      pages += 1;
      assert.ok(pages <= 100, `exceeded client MAX_PAGES (100) on page ${pages}`);
      pageGets = 0;
      const params = new URLSearchParams();
      if (cursor) params.set("after", cursor);
      if (continuation !== undefined) params.set("continuation", continuation);
      const qs = params.toString();
      const resp = await get(env, `/runs${qs ? `?${qs}` : ""}`, token);
      assert.equal(resp.status, 200);
      const doc = await resp.json();
      assert.ok(pageGets <= 32, `expected <= 32 kv.get() calls per response, got ${pageGets}`);
      perPageGets.push(pageGets);
      collected.push(...doc.runs.map((r) => r.run_id));
      if (!doc.more) break;
      const nextCursor = doc.next_cursor ?? cursor;
      const nextContinuation = doc.continuation;
      const stateKey = `${nextCursor || ""}|${nextContinuation ?? ""}`;
      assert.ok(!seenStates.has(stateKey), `pagination state did not advance: ${stateKey}`);
      seenStates.add(stateKey);
      cursor = nextCursor;
      continuation = nextContinuation;
    }
    return { collected, pages, perPageGets };
  };

  // 1 new run after 3,249 retained runs (total 3,250 > 3,201)
  const single = await drain(id(totalRuns - 2));
  assert.deepEqual(single.collected, [id(totalRuns - 1)]);
  assert.equal(single.pages, 4);
  assert.equal(totalGets, 1);
  assert.equal(listCalls[0].limit, 1000);

  // 50 new runs after 3,200 retained runs: splits across 32 + 18 reads keeping continuation
  totalGets = 0;
  listCalls.length = 0;
  const fifty = await drain(id(3199));
  assert.equal(fifty.collected.length, 50);
  assert.equal(fifty.collected[0], id(3200));
  assert.equal(fifty.collected[49], id(3249));
  assert.equal(fifty.pages, 5);
  assert.deepEqual(fifty.perPageGets, [0, 0, 0, 32, 18]);
  assert.equal(totalGets, 50);
  assert.equal(listCalls[3].cursor, "3000");
  assert.equal(listCalls[4].cursor, "3000");
});

test("VL-07: fetchSource and fetchJwks stop streaming and cancel once response exceeds byte limits", async () => {
  const chunk1MiB = new Uint8Array(1024 * 1024);
  let chunksPulled = 0;
  let sourceCanceled = false;
  const oversizedStream = new ReadableStream({
    pull(controller) {
      chunksPulled += 1;
      if (chunksPulled <= 20) {
        controller.enqueue(chunk1MiB);
      } else {
        controller.close();
      }
    },
    cancel() {
      sourceCanceled = true;
    },
  });

  const kv = new FakeKV();
  const env = {
    VINTAGELOG_KV: kv,
    VINTAGELOG_SOURCES: JSON.stringify([["altme_fng", FNG]]),
    VINTAGELOG_ALLOWED_ORIGINS: TEST_ALLOWED_ORIGINS,
    OIDC_REPOSITORY: TEST_REPO,
    OIDC_REPOSITORY_OWNER_ID: TEST_OWNER_ID,
    OIDC_WORKFLOW_REFS: TEST_WORKFLOW_REF,
    TEST_DEPS: {
      fetch: async () => new Response(oversizedStream, { status: 200 }),
      sleep: async () => {},
      now: () => new Date(T0),
      random: () => 0.5,
      cache: new FakeCache(),
    },
  };

  await worker.scheduled({ cron: "0 * * * *", scheduledTime: T0 }, env);
  const rec = JSON.parse([...kv.data.values()][0]);
  assert.equal(rec.sources[0].http_status, 200);
  assert.equal(rec.sources[0].error, "response larger than 8388608 bytes");
  assert.equal(rec.sources[0].attempts.length, 1);
  assert.ok(chunksPulled <= 10, `expected stream to stop right after 8 MiB, pulled ${chunksPulled} MiB`);
  assert.equal(sourceCanceled, true, "expected oversized source stream to be canceled");

  // JWKS response also stops streaming and cancels once exceeding 256 KiB
  const chunk64KiB = new Uint8Array(64 * 1024);
  let jwksPulled = 0;
  let jwksCanceled = false;
  const oversizedJwks = new ReadableStream({
    pull(controller) {
      jwksPulled += 1;
      if (jwksPulled <= 16) {
        controller.enqueue(chunk64KiB);
      } else {
        controller.close();
      }
    },
    cancel() {
      jwksCanceled = true;
    },
  });
  const ctx = await servingEnv();
  ctx.env.TEST_DEPS.fetch = async (url) => {
    if (url === JWKS) return new Response(oversizedJwks, { status: 200 });
    throw new Error(`unexpected fetch ${url}`);
  };
  const r = await get(ctx.env, "/runs", await jwt(ctx.keys.privateKey));
  assert.equal(r.status, 401);
  assert.ok(jwksPulled <= 6, `expected JWKS stream to stop right after 256 KiB, pulled ${jwksPulled} chunks`);
  assert.equal(jwksCanceled, true, "expected oversized JWKS stream to be canceled");
});


// --- Shared retry policy (worker/fetch-policy-vectors.json, also run by tests/test_fetch_policy.py) ---

const VECTORS = JSON.parse(
  readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), "fetch-policy-vectors.json"), "utf8"),
);

function vectorDeps(responses, extra = {}) {
  let t = T0;
  const sleeps = [];
  let i = 0;
  return {
    sleeps,
    d: {
      fetch: async () => {
        const r = responses[Math.min(i++, responses.length - 1)];
        if (r.network_error) throw new TypeError("network down");
        const headers = r.retry_after ? { "Retry-After": r.retry_after } : {};
        return new Response(r.status === 200 ? "{}" : "", { status: r.status, headers });
      },
      sleep: async (ms) => {
        sleeps.push(ms);
        t += ms;
      },
      now: () => new Date(t),
      random: () => 0,
      ...extra,
    },
  };
}

for (const c of VECTORS.cases) {
  test(`fetch policy: ${c.name}`, async () => {
    const extra = c.deadline_s ? { sourceDeadlineMs: c.deadline_s * 1000 } : {};
    const { d, sleeps } = vectorDeps(c.responses, extra);
    const out = await fetchSource({ id: "s", url: FNG, headers: {} }, TEST_USER_AGENT, d);
    assert.deepEqual(out.attempts.map((a) => a.status), c.expect.statuses);
    assert.deepEqual(sleeps.map((ms) => ms / 1000), c.expect.sleeps_s);
    assert.equal(out.error === null && out.http_status === 200, c.expect.ok);
    if (c.expect.error !== undefined) assert.equal(out.error, c.expect.error);
  });
}

test("the deadline also shortens the attempt timeout", async () => {
  const seen = [];
  const { d } = vectorDeps([{ status: 200 }], { sourceDeadlineMs: 5000 });
  const inner = d.fetch;
  d.fetch = async (url, init) => {
    seen.push(init.signal);
    return inner(url, init);
  };
  const out = await fetchSource({ id: "s", url: FNG, headers: {} }, TEST_USER_AGENT, d);
  assert.equal(out.http_status, 200);
  assert.equal(seen.length, 1);
  assert.ok(seen[0] instanceof AbortSignal);
});

test("collection fetches at most six sources at a time", async () => {
  const many = Array.from({ length: 15 }, (_, i) => [`src_${i}`, `${FNG}&n=${i}`]);
  let active = 0;
  let peak = 0;
  const { env } = makeEnv({}, { sources: many });
  env.TEST_DEPS = {
    ...env.TEST_DEPS,
    fetch: async () => {
      active++;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, 2));
      active--;
      return new Response("{}", { status: 200 });
    },
  };
  await worker.scheduled({ cron: "0 * * * *", scheduledTime: T0 }, env, { waitUntil() {} });
  assert.ok(peak > 1, `peak ${peak}`);
  assert.ok(peak <= 6, `peak ${peak}`);
});

test("GET /runs names stored keys that are not run ids", async () => {
  const { env, kv, keys } = await servingEnv();
  await kv.put("run/not-a-run-id", "{}");
  await kv.put("run/20261107T000000Z/extra", "{}");
  const token = await jwt(keys.privateKey);
  const doc = await (await get(env, "/runs", token)).json();
  assert.deepEqual(doc.runs.map((x) => x.run_id), ["20261105T000000Z", "20261105T120000Z", "20261106T000000Z"]);
  assert.deepEqual([...doc.invalid_keys].sort(), ["run/20261107T000000Z/extra", "run/not-a-run-id"]);
});

test("GET /runs leaves invalid_keys out when every key is a run id", async () => {
  const { env, keys } = await servingEnv();
  const doc = await (await get(env, "/runs", await jwt(keys.privateKey))).json();
  assert.equal("invalid_keys" in doc, false);
});

test("GET /runs sizes a page without re-encoding it for every record", async () => {
  const { env, kv, keys } = await servingEnv();
  for (let i = 0; i < 40; i++) {
    const id = `20261108T00${String(i).padStart(2, "0")}00Z`;
    await kv.put(`run/${id}`, JSON.stringify({ run_id: id, sources: [], pad: "x".repeat(2000) }));
  }
  const token = await jwt(keys.privateKey);
  const realStringify = JSON.stringify;
  let encoded = 0;
  JSON.stringify = (...args) => {
    const out = realStringify(...args);
    if (typeof out === "string") encoded += out.length;
    return out;
  };
  let body;
  try {
    body = await (await get(env, "/runs", token)).text();
  } finally {
    JSON.stringify = realStringify;
  }
  assert.equal(JSON.parse(body).runs.length, 32);
  // Re-encoding the growing page once per record would encode about 16 times the page.
  assert.ok(encoded < body.length * 4, `encoded ${encoded} bytes for a ${body.length}-byte page`);
});
