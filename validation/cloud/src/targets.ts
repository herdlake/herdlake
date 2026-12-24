import { readFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import { createClient } from "@libsql/client";
import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { ApiBudget, assertTestName } from "./guard.ts";

export type Meta = Record<string, unknown>;

export interface Target {
  /** Runs all statements in one transaction and returns per-statement metadata. */
  exec(sql: string[]): Promise<Meta[]>;
  query(sql: string): Promise<unknown[][]>;
  reset(): Promise<void>;
  close(): Promise<void>;
}

export interface TargetFactory {
  name: string;
  start(): Promise<Target>;
}

interface Result {
  rows: unknown[][];
  meta: Meta;
}
type Run = (sql: string[]) => Promise<Result[]>;

const RESOURCE = "herdlake-test-v4";

function target(run: Run, close: () => Promise<void> = async () => {}): Target {
  const query = async (sql: string) => (await run([sql]))[0].rows;
  return {
    exec: async (sql) => (await run(sql)).map((r) => r.meta),
    query,
    async reset() {
      const tables = await query(
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND substr(name, 1, 4) <> '_cf_'",
      );
      // The change table goes last: triggers on other tables refer to it.
      const names = tables.map((r) => String(r[0])).sort((a, b) => Number(a.startsWith("_herd")) - Number(b.startsWith("_herd")));
      if (names.length > 0) await run(names.map((n) => `DROP TABLE "${n.replaceAll('"', '""')}"`));
    },
    close,
  };
}

async function viaWorker(send: (body: string) => Promise<{ ok: boolean; text(): Promise<string> }>, kind: string, statements: string[]) {
  const response = await send(JSON.stringify({ target: kind, statements }));
  const text = await response.text();
  if (!response.ok) throw new Error(text);
  return JSON.parse(text) as Result[];
}

function localWorker(kind: "d1" | "do"): TargetFactory {
  return {
    name: `local ${kind}`,
    async start() {
      const source = readFileSync(new URL("./worker.ts", import.meta.url), "utf8");
      const mf = new Miniflare(convertV4MiniflareOptions({
        modules: true,
        script: stripTypeScriptTypes(source),
        compatibilityDate: "2026-12-01",
        d1Databases: { DB: "v4" },
        durableObjects: { OBJ: { className: "TestObject", useSQLite: true } },
        bindings: { TEST_SECRET: "local" },
      }));
      const send = (body: string) =>
        mf.dispatchFetch("http://localhost/", { method: "POST", body, headers: { "x-test-secret": "local" } });
      return target((sql) => viaWorker(send, kind, sql), () => mf.dispose());
    },
  };
}

const libsql: TargetFactory = {
  name: "libsql",
  async start() {
    const client = createClient({ url: "http://127.0.0.1:34901", intMode: "string" });
    return target(
      async (sql) =>
        (await client.batch(sql, "write")).map((r) => ({
          rows: r.rows.map((row) => r.columns.map((_, i) => row[i])),
          meta: { changes: r.rowsAffected },
        })),
      async () => client.close(),
    );
  },
};

function env(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
}

/** D1 through the public HTTP API, the way the poller reaches it. */
const remoteD1: TargetFactory = {
  name: "remote d1 (HTTP API)",
  async start() {
    assertTestName(RESOURCE);
    const budget = new ApiBudget();
    const base = `https://api.cloudflare.com/client/v4/accounts/${env("CLOUDFLARE_ACCOUNT_ID")}/d1/database`;
    const call = async (path: string, init: RequestInit = {}) => {
      await budget.take();
      const response = await fetch(base + path, {
        ...init,
        headers: { authorization: `Bearer ${env("CLOUDFLARE_API_TOKEN")}`, "content-type": "application/json" },
      });
      const body = (await response.json()) as { success: boolean; errors: unknown; result: any };
      if (!body.success) throw new Error(JSON.stringify(body.errors));
      return body.result;
    };
    const found = ((await call(`?name=${RESOURCE}`)) as { name: string; uuid: string }[]).find((d) => d.name === RESOURCE);
    if (!found) throw new Error(`D1 database ${RESOURCE} does not exist`);
    return target(async (sql) => {
      const body = JSON.stringify(sql.length === 1 ? { sql: sql[0] } : { batch: sql.map((s) => ({ sql: s })) });
      const results = (await call(`/${found.uuid}/raw`, { method: "POST", body })) as { results: { rows: unknown[][] }; meta: Meta }[];
      return results.map((r) => ({ rows: r.results.rows, meta: r.meta }));
    });
  },
};

function remoteWorker(kind: "d1" | "do"): TargetFactory {
  return {
    name: `remote ${kind} (Worker)`,
    async start() {
      const url = env("V4_WORKER_URL");
      assertTestName(new URL(url).hostname);
      const send = (body: string) =>
        fetch(url, { method: "POST", body, headers: { "x-test-secret": env("V4_WORKER_SECRET") } });
      return target((sql) => viaWorker(send, kind, sql));
    },
  };
}

export function openTargets(which: string): TargetFactory[] {
  if (which === "local") return [localWorker("d1"), localWorker("do"), libsql];
  if (which === "remote") {
    process.loadEnvFile(new URL("../../../../.env", import.meta.url).pathname);
    return [remoteD1, remoteWorker("d1"), remoteWorker("do")];
  }
  throw new Error(`unknown target "${which}"`);
}
