// End-to-end harness for the Rust tests (crates/herdlake/tests/push_sdk.rs).
//
//   node test/harness.ts --url <herdlake url> --token <push token> --secret <test secret> [--count]
//
// Bundles test/fixtures/worker.ts, runs it in Miniflare (workerd) with two D1
// bindings and the Room Durable Object, and serves the libSQL routes from
// Node with the libsql() adapter against the local libSQL server. Prints one
// JSON line {"worker": "<url>", "node": "<url>"} and exits when stdin closes.
//
// The libSQL server is HERDLAKE_TEST_LIBSQL_URL (default the local one), with
// the auth token HERDLAKE_TEST_LIBSQL_TOKEN when set (both from the
// environment, so the token never shows in a process list).
//
// With --count, the SDK reaches Herdlake through a proxy in this process that
// records every /v1/ingest exchange; POST /stats on the node URL returns them.

import { createServer, request } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { parseArgs } from "node:util";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createClient } from "@libsql/client";
import { libsql } from "../src/index.ts";
import type { LibsqlHandle } from "../src/index.ts";

const LIBSQL_URL = process.env.HERDLAKE_TEST_LIBSQL_URL ?? "http://127.0.0.1:34901";
const LIBSQL_TOKEN = process.env.HERDLAKE_TEST_LIBSQL_TOKEN || undefined;
const LIBSQL_SOURCE = "libpush";

const { values } = parseArgs({
  options: {
    url: { type: "string" },
    token: { type: "string" },
    secret: { type: "string" },
    count: { type: "boolean" },
  },
});
if (!values.url || !values.token || !values.secret) {
  console.error("usage: node test/harness.ts --url <herdlake url> --token <token> --secret <secret>");
  process.exit(2);
}
const upstreamUrl = values.url;
const token = values.token;
const secret = values.secret;

const here = dirname(fileURLToPath(import.meta.url));

// ---------------------------------------------------------------- counting proxy

/** One /v1/ingest exchange as the proxy saw it. Times are Unix epoch milliseconds. */
interface Exchange {
  db: string;
  start: number;
  end: number;
  status: number;
  wake: boolean;
  op?: string;
  /** Id of the job whose result the request carried. */
  resultJob?: string;
  resultError: boolean;
  /** Rows of the result's last statement (the changes, for a read job). */
  resultRows: number;
  /** Id of the job the reply handed out. */
  job?: string;
  /** The handed-out job reads the change table. */
  read: boolean;
  idle: boolean;
}

const exchanges: Exchange[] = [];
const nowMs = (): number => performance.timeOrigin + performance.now();
/** The statement that reads changes, as poll_sql in herdlake-core writes it. */
const READ_HEAD = "SELECT seq, nonce, tbl";

async function startProxy(target: string): Promise<string> {
  const proxy = createServer(async (req, res) => {
    const start = nowMs();
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const body = Buffer.concat(chunks);
    let parsed: any = {};
    try {
      parsed = JSON.parse(body.toString("utf8"));
    } catch {
      // Forwarded as it is; the server answers 400.
    }
    const headers = { ...req.headers };
    delete headers.host;
    const upstream = request(new URL(req.url ?? "/", target), { method: req.method, headers }, async (up) => {
      const out: Buffer[] = [];
      for await (const c of up) out.push(c as Buffer);
      const text = Buffer.concat(out);
      let reply: any = {};
      try {
        reply = JSON.parse(text.toString("utf8"));
      } catch {
        // Not JSON (413, 503): recorded by status only.
      }
      const results = parsed?.result?.results;
      const last = Array.isArray(results) && results.length > 0 ? results[results.length - 1] : undefined;
      const statements: unknown[] = Array.isArray(reply?.job?.statements) ? reply.job.statements : [];
      exchanges.push({
        db: String(parsed?.db ?? ""),
        start,
        end: nowMs(),
        status: up.statusCode ?? 0,
        wake: parsed?.wake === true,
        op: typeof parsed?.op === "string" ? parsed.op : undefined,
        resultJob: typeof parsed?.result?.job === "string" ? parsed.result.job : undefined,
        resultError: typeof parsed?.result?.error === "string",
        resultRows: Array.isArray(last?.rows) ? last.rows.length : 0,
        job: typeof reply?.job?.id === "string" ? reply.job.id : undefined,
        read: statements.some((s) => typeof s === "string" && s.startsWith(READ_HEAD)),
        idle: reply?.idle === true,
      });
      res.writeHead(up.statusCode ?? 502, up.headers);
      res.end(text);
    });
    upstream.on("error", () => {
      if (!res.headersSent) res.writeHead(502);
      res.end();
    });
    upstream.end(body);
  });
  await new Promise<void>((r) => proxy.listen(0, "127.0.0.1", r));
  const a = proxy.address();
  return `http://127.0.0.1:${typeof a === "object" && a ? a.port : 0}`;
}

const herdlakeUrl = values.count ? await startProxy(upstreamUrl) : upstreamUrl;

async function bundle(): Promise<string> {
  const out = await build({
    entryPoints: [join(here, "fixtures", "worker.ts")],
    bundle: true,
    format: "esm",
    platform: "neutral",
    target: "es2022",
    conditions: ["workerd", "worker", "browser"],
    external: ["cloudflare:*", "node:*"],
    write: false,
    logLevel: "silent",
  });
  return out.outputFiles[0]!.text;
}

// Miniflare 5 takes a new option shape; the classic one is converted.
const mf = new Miniflare(
  convertV4MiniflareOptions({
  workers: [
    {
      name: "herdlake-test-p3",
      modules: [{ type: "ESModule", path: "worker.js", contents: await bundle() }],
      compatibilityDate: "2026-12-01",
      // The SDK detects reentrant exclusive sections with AsyncLocalStorage, which needs nodejs_compat.
      compatibilityFlags: ["nodejs_compat"],
      d1Databases: ["DB_A", "DB_B"],
      durableObjects: { ROOM: { className: "Room", useSQLite: true } },
      bindings: { HERDLAKE_URL: herdlakeUrl, HERDLAKE_TOKEN: token, TEST_SECRET: secret },
      // workerd reaches the Herdlake server on 127.0.0.1 directly; no outboundService needed.
    },
  ],
  host: "127.0.0.1",
  port: 0,
  }),
);
const workerUrl = (await mf.ready).toString().replace(/\/$/, "");

// ---------------------------------------------------------------- libSQL routes

const rawClient = createClient({ url: LIBSQL_URL, authToken: LIBSQL_TOKEN });
const handles = new Map<string, LibsqlHandle>();

function handleFor(name: string): LibsqlHandle {
  let h = handles.get(name);
  if (!h) {
    h = libsql(rawClient, { url: herdlakeUrl, token, source: LIBSQL_SOURCE, db: name });
    handles.set(name, h);
  }
  return h;
}

async function readBody(req: IncomingMessage): Promise<any> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  const text = Buffer.concat(chunks).toString("utf8");
  return text ? JSON.parse(text) : {};
}

function send(res: ServerResponse, status: number, value: unknown): void {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(value));
}

/** Every table a libSQL route touches must carry the name's prefix. */
function checkPrefix(name: string, statements: string[]): void {
  const prefix = `herdlake_test_p3_${name}_`;
  for (const s of statements) {
    if (!s.includes(prefix)) throw new Error(`a statement does not use the table prefix ${prefix}`);
  }
}

const node = createServer(async (req, res) => {
  try {
    if (req.headers["x-test-secret"] !== secret) return send(res, 403, { error: "forbidden" });
    const parts = new URL(req.url ?? "/", "http://x").pathname.split("/").filter(Boolean);
    if (req.method === "POST" && parts.length === 1 && parts[0] === "stats") {
      return send(res, 200, { exchanges });
    }
    if (req.method !== "POST" || parts[0] !== "libsql" || parts.length !== 3 || !/^[a-z0-9_]+$/.test(parts[1]!)) {
      return send(res, 404, { error: "not found" });
    }
    const name = parts[1]!;
    const body = await readBody(req);
    const h = handleFor(name);
    const statements: string[] = body.statements ?? [];
    switch (parts[2]) {
      case "exec":
        checkPrefix(name, statements);
        await h.client.batch(statements, "write");
        return send(res, 200, { db: name });
      case "query": {
        checkPrefix(name, [body.sql ?? ""]);
        const rs = await h.client.execute(body.sql);
        return send(res, 200, {
          db: name,
          columns: [...rs.columns],
          rows: rs.rows.map((r: ArrayLike<unknown>) =>
            Array.from(r, (v) => (typeof v === "bigint" ? Number(v) : v)),
          ),
        });
      }
      case "migrate":
        checkPrefix(name, statements);
        await h.migrate(async () => {
          await rawClient.batch(statements, "write");
        });
        return send(res, 200, { db: name });
      case "uninstall":
        await h.uninstall();
        return send(res, 200, { db: name });
    }
    return send(res, 404, { error: "not found" });
  } catch (e) {
    send(res, 500, { error: e instanceof Error ? e.message : String(e) });
  }
});
await new Promise<void>((r) => node.listen(0, "127.0.0.1", r));
const addr = node.address();
const nodeUrl = `http://127.0.0.1:${typeof addr === "object" && addr ? addr.port : 0}`;

let closing = false;
async function shutdown(): Promise<void> {
  if (closing) return;
  closing = true;
  node.closeAllConnections();
  node.close();
  rawClient.close();
  await mf.dispose().catch(() => {});
  process.exit(0);
}
process.stdin.on("end", shutdown);
process.stdin.on("close", shutdown);
process.stdin.resume();
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

process.stdout.write(JSON.stringify({ worker: workerUrl, node: nodeUrl }) + "\n");
