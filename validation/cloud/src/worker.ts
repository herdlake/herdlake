import { DurableObject } from "cloudflare:workers";

interface Env {
  DB: D1Database;
  OBJ: DurableObjectNamespace<TestObject>;
  TEST_SECRET?: string;
}

interface Call {
  target: "d1" | "do";
  statements: string[];
}

/** Runs arbitrary SQL against throwaway test storage, behind a secret. */
export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    if (!env.TEST_SECRET || request.headers.get("x-test-secret") !== env.TEST_SECRET) {
      return new Response("forbidden", { status: 403 });
    }
    const call = (await request.json()) as Call;
    try {
      if (call.target === "do") {
        return Response.json(await env.OBJ.get(env.OBJ.idFromName("v4")).run(call.statements));
      }
      const results = await env.DB.batch(call.statements.map((s) => env.DB.prepare(s)));
      return Response.json(results.map((r) => ({ rows: r.results.map((o) => Object.values(o as object)), meta: r.meta })));
    } catch (e) {
      return new Response(String(e), { status: 400 });
    }
  },
};

export class TestObject extends DurableObject<Env> {
  run(statements: string[]) {
    return this.ctx.storage.transactionSync(() =>
      statements.map((s) => {
        const cursor = this.ctx.storage.sql.exec(s);
        const rows = [...cursor.raw()];
        return { rows, meta: { rows_read: cursor.rowsRead, rows_written: cursor.rowsWritten } };
      }),
    );
  }
}
