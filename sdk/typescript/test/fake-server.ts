import { DatabaseSync } from "node:sqlite";
import type { Executor, WireRows } from "../src/index.ts";

export interface Recorded {
  url: string;
  headers: Headers;
  body: any;
  at: number;
}

export type Step =
  | { job: { id: string; statements: string[] } }
  | { idle: true }
  | { ok: true }
  | { status: number; body?: unknown }
  | { throw: Error }
  | ((req: Recorded) => Step | Promise<Step>);

/** An in-process stand-in for fetch that speaks the push protocol. Steps are consumed in order; once the script is empty every request is answered idle (or ok for control operations). */
export class FakeServer {
  requests: Recorded[] = [];
  script: Step[] = [];
  fetch: typeof fetch;

  constructor() {
    this.fetch = (async (input: any, init?: any) => {
      const body = JSON.parse(init.body);
      const rec: Recorded = {
        url: String(input),
        headers: new Headers(init.headers),
        body,
        at: Date.now(),
      };
      this.requests.push(rec);
      let step: Step | undefined = this.script.shift();
      while (typeof step === "function") step = await step(rec);
      if (!step) step = body.op ? { ok: true } : { idle: true };
      if ("throw" in step) throw step.throw;
      if ("status" in step) {
        return new Response(JSON.stringify(step.body ?? {}), {
          status: step.status,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response(JSON.stringify(step), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }) as typeof fetch;
  }

  job(id: string, statements: string[]): this {
    this.script.push({ job: { id, statements } });
    return this;
  }
  idle(): this {
    this.script.push({ idle: true });
    return this;
  }
  push(...steps: Step[]): this {
    this.script.push(...steps);
    return this;
  }
}

/** An executor on a node:sqlite database: BEGIN, run all, COMMIT, ROLLBACK on error. */
export class SqliteExecutor implements Executor {
  kind = "libsql" as const;
  calls: string[][] = [];
  db: DatabaseSync;
  onRun?: (statements: string[]) => void;

  constructor(db = new DatabaseSync(":memory:")) {
    this.db = db;
  }

  async run(statements: string[]): Promise<WireRows[]> {
    this.calls.push(statements);
    this.onRun?.(statements);
    this.db.exec("BEGIN");
    try {
      const out: WireRows[] = [];
      for (const s of statements) {
        const st = this.db.prepare(s);
        const cols = st.columns().map((c) => c.name);
        if (cols.length === 0) {
          st.run();
          out.push({ columns: [], rows: [] });
          continue;
        }
        st.setReadBigInts(true);
        const rows = st.all() as Record<string, unknown>[];
        out.push({
          columns: cols,
          rows: rows.map((r) => cols.map((c) => toWire(r[c]))),
        });
      }
      this.db.exec("COMMIT");
      return out;
    } catch (e) {
      this.db.exec("ROLLBACK");
      throw e;
    }
  }
}

function toWire(v: unknown): number | string | null {
  if (typeof v === "bigint") return Number(v);
  return v as number | string | null;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
