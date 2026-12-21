// Optional integration test. The production Worker runs unchanged in workerd.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { Miniflare, Response, convertV4MiniflareOptions } from "miniflare";

const provider = "https://provider.example.com";
const issuer = "https://issuer.example.com";
const repository = "example-org/vintagelog-smoke";
const owner = "123456";
const workflow = repository + "/.github/workflows/collect.yml@refs/heads/main";
const audience = "vintagelog-smoke";
const payload = '{"data":[{"value":"40"}]}';
const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");

async function localIdentity() {
  const algorithm = "RSASSA-PKCS1-v1_5";
  const keys = await crypto.subtle.generateKey(
    { name: algorithm, modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
    true,
    ["sign", "verify"],
  );
  const publicKey = await crypto.subtle.exportKey("jwk", keys.publicKey);
  const iat = Math.floor(Date.now() / 1000);
  const header = encode({ alg: "RS256", kid: "smoke", typ: "JWT" });
  const claims = encode({
    iss: issuer, aud: audience, iat, nbf: iat, exp: iat + 300,
    repository, repository_owner_id: owner, workflow_ref: workflow,
  });
  const body = header + "." + claims;
  const signature = await crypto.subtle.sign(algorithm, keys.privateKey, Buffer.from(body));
  return {
    jwks: { keys: [{ ...publicKey, kid: "smoke", alg: "RS256", use: "sig" }] },
    token: body + "." + Buffer.from(signature).toString("base64url"),
  };
}

test("scheduled Worker records reach Python replay through the runs export", async () => {
  const { jwks, token } = await localIdentity();
  const paths = [];
  const mf = new Miniflare(convertV4MiniflareOptions({
    modules: [
      // Expose only the default event handler as an entrypoint; Node unit tests
      // still import the worker module's named constants.
      { type: "ESModule", path: "entry.mjs", contents: 'export { default } from "./worker.js";' },
      { type: "ESModule", path: "worker.js", contents: readFileSync(new URL("../worker.js", import.meta.url)) },
    ],
    compatibilityDate: "2026-01-01",
    cf: false,
    kvNamespaces: ["VINTAGELOG_KV"],
    bindings: {
      VINTAGELOG_SOURCES: JSON.stringify([
        ["ok", provider + "/ok"],
        ["forbidden", provider + "/forbidden"],
        ["unavailable", provider + "/unavailable"],
      ]),
      VINTAGELOG_ALLOWED_ORIGINS: provider,
      OIDC_ISSUER: issuer,
      OIDC_AUDIENCE: audience,
      OIDC_REPOSITORY: repository,
      OIDC_REPOSITORY_OWNER_ID: owner,
      OIDC_WORKFLOW_REFS: workflow,
    },
    // All outbound Worker requests terminate in this fixture; never fetch externally.
    outboundService: async (request) => {
      paths.push(request.url);
      switch (request.url) {
        case provider + "/ok":
          return new Response(payload, { headers: { "Content-Type": "application/json" } });
        case provider + "/forbidden":
          return new Response("forbidden", { status: 403 });
        case provider + "/unavailable":
          return new Response("unavailable", { status: 451 });
        case issuer + "/.well-known/jwks":
          return Response.json(jwks);
        default:
          throw new Error("Unexpected fixture URL: " + request.url);
      }
    },
  }));
  try {
    const worker = await mf.getWorker();
    await worker.scheduled({ cron: "0 * * * *", scheduledTime: Date.now() });
    const response = await mf.dispatchFetch("https://worker.example.com/runs", {
      headers: { Authorization: "Bearer " + token },
    });
    const responseBody = await response.text();
    assert.equal(response.status, 200, responseBody);
    assert.deepEqual(paths.sort(), [
      issuer + "/.well-known/jwks", provider + "/forbidden", provider + "/ok", provider + "/unavailable",
    ]);
    execFileSync(process.env.PYTHON || "python", ["-m", "worker.smoke.replay"], {
      cwd: fileURLToPath(new URL("../../", import.meta.url)),
      input: responseBody,
      stdio: ["pipe", "inherit", "inherit"],
    });
  } finally {
    await mf.dispose();
  }
});
