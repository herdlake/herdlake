// The Worker the end-to-end tests run in Miniflare: two D1 bindings and a
// SQLite-backed Durable Object class, each connected to Herdlake through the
// SDK, behind a few test routes. Bundled by test/harness.ts.

import { DurableObject } from "cloudflare:workers";
import { d1, durableObject, wakeAll } from "../../src/index.ts";
import type { D1Handle, DurableObjectHandle } from "../../src/index.ts";

interface Env {
  DB_A: any;
  DB_B: any;
  ROOM: any;
  HERDLAKE_URL: string;
  HERDLAKE_TOKEN: string;
  TEST_SECRET: string;
}

type Body = { statements?: string[]; sql?: string; names?: string[] };

function json(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/** Raw rows of a cursor. */
function cursorRows(c: { columnNames: string[]; raw(): Iterable<unknown[]> }) {
  return { columns: c.columnNames, rows: [...c.raw()] };
}

export class Room extends DurableObject<Env> {
  #hl: DurableObjectHandle | undefined;
  /** Tells instances apart, so a test can see that an eviction made a new one. */
  #instance = crypto.randomUUID();

  /**
   * The SDK is connected on first use rather than in the constructor, so that
   * /seed can write as an object that existed before the SDK was added. A real
   * class connects in its constructor.
   */
  get hl(): DurableObjectHandle {
    this.#hl ??= durableObject(this.ctx, {
      url: this.env.HERDLAKE_URL,
      token: this.env.HERDLAKE_TOKEN,
      source: "rooms",
      // Short sessions so the alarm path is exercised too.
      sessionLimitMs: 20_000,
    });
    return this.#hl;
  }

  id(): string {
    return this.ctx.id.toString();
  }

  async alarm(): Promise<void> {
    await this.hl.alarm();
  }

  herdlakeWake() {
    return this.hl.sync();
  }

  exec(statements: string[]) {
    const sql = this.hl.sql;
    this.ctx.storage.transactionSync(() => {
      for (const s of statements) sql.exec(s);
    });
    return { db: this.id() };
  }

  seed(statements: string[]) {
    this.ctx.storage.transactionSync(() => {
      for (const s of statements) this.ctx.storage.sql.exec(s);
    });
    return { db: this.id() };
  }

  query(sql: string) {
    // Reads do not connect the SDK.
    return { db: this.id(), ...cursorRows(this.ctx.storage.sql.exec(sql)) };
  }

  async migrate(statements: string[]) {
    await this.hl.migrate(() => {
      this.ctx.storage.transactionSync(() => {
        for (const s of statements) this.ctx.storage.sql.exec(s);
      });
    });
    return { db: this.id() };
  }

  async uninstall() {
    await this.hl.uninstall();
    return { db: this.id() };
  }

  /** What a real class does in its constructor: connect the SDK. */
  attach() {
    void this.hl;
    return { db: this.id(), instance: this.#instance };
  }

  /** Resets the object as an eviction does: the next call runs a new instance on the same storage. */
  evict() {
    this.ctx.abort("evicted by the test");
  }
}

function d1Handle(env: Env, which: string, ctx: ExecutionContext): D1Handle {
  const binding = which === "a" ? env.DB_A : env.DB_B;
  return d1(binding, ctx, {
    url: env.HERDLAKE_URL,
    token: env.HERDLAKE_TOKEN,
    source: "d1push",
    db: which,
  });
}

async function d1Route(env: Env, ctx: ExecutionContext, which: string, action: string, body: Body) {
  const h = d1Handle(env, which, ctx);
  const db = h.db as any;
  const binding = which === "a" ? env.DB_A : env.DB_B;
  switch (action) {
    case "exec":
      await db.batch((body.statements ?? []).map((s) => db.prepare(s)));
      return { db: which };
    case "query": {
      const raw = (await db.prepare(body.sql ?? "").raw({ columnNames: true })) as unknown[][];
      const [columns, ...rows] = raw;
      return { db: which, columns: columns ?? [], rows };
    }
    case "seed":
      // The raw binding: a write the SDK does not see.
      await binding.batch((body.statements ?? []).map((s) => binding.prepare(s)));
      return { db: which };
    case "migrate":
      await h.migrate(async () => {
        await binding.batch((body.statements ?? []).map((s) => binding.prepare(s)));
      });
      return { db: which };
    case "uninstall":
      await h.uninstall();
      return { db: which };
  }
  return undefined;
}

async function doRoute(env: Env, name: string, action: string, body: Body) {
  const stub = env.ROOM.get(env.ROOM.idFromName(name));
  switch (action) {
    case "exec":
      return stub.exec(body.statements ?? []);
    case "seed":
      return stub.seed(body.statements ?? []);
    case "query":
      return stub.query(body.sql ?? "");
    case "migrate":
      return stub.migrate(body.statements ?? []);
    case "uninstall":
      return stub.uninstall();
    case "attach":
      return stub.attach();
    case "evict":
      try {
        await stub.evict();
      } catch {
        // abort() fails the call that made it.
      }
      return { evicted: true };
  }
  return undefined;
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    if (!env.TEST_SECRET || request.headers.get("x-test-secret") !== env.TEST_SECRET) {
      return json({ error: "forbidden" }, 403);
    }
    if (request.method !== "POST") return json({ error: "method not allowed" }, 405);
    const parts = new URL(request.url).pathname.split("/").filter(Boolean);
    let body: Body = {};
    try {
      const text = await request.text();
      if (text) body = JSON.parse(text);
    } catch {
      return json({ error: "bad json" }, 400);
    }
    try {
      let out: unknown;
      if (parts[0] === "d1" && parts.length === 3 && (parts[1] === "a" || parts[1] === "b")) {
        out = await d1Route(env, ctx, parts[1], parts[2]!, body);
      } else if (parts[0] === "do" && parts.length === 2 && parts[1] === "wake") {
        out = await wakeAll(env.ROOM, body.names ?? []);
      } else if (parts[0] === "do" && parts.length === 3) {
        out = await doRoute(env, decodeURIComponent(parts[1]!), parts[2]!, body);
      }
      if (out === undefined) return json({ error: "not found" }, 404);
      return json(out);
    } catch (e) {
      return json({ error: errorText(e) }, 500);
    }
  },
};
