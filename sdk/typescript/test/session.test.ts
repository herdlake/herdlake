import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Session, toWireValue, uninstallStatements } from "../src/index.ts";
import type { Endpoint, Executor, WireRows } from "../src/index.ts";
import { parseIngestRequest, parseReply, buildRequest } from "../src/wire.ts";
import { FakeServer, SqliteExecutor, sleep } from "./fake-server.ts";

const TOKEN = "secret-token-abc-123456";

function setup(opts: { limitMs?: number; holdMs?: number } = {}) {
  const server = new FakeServer();
  const exec = new SqliteExecutor();
  const endpoint: Endpoint = {
    url: "https://herdlake.test",
    token: TOKEN,
    source: "app",
    db: "db-1",
    fetch: server.fetch,
  };
  const session = new Session(endpoint, exec, {
    limitMs: opts.limitMs ?? 5000,
    holdMs: opts.holdMs ?? 50,
  });
  return { server, exec, session, endpoint };
}

function triggers(exec: SqliteExecutor): string[] {
  return (
    exec.db.prepare("SELECT name FROM sqlite_schema WHERE type = 'trigger' ORDER BY name").all() as {
      name: string;
    }[]
  ).map((r) => r.name);
}

test("the first request wakes and carries no result", async () => {
  const { server, session } = setup();
  assert.equal(await session.notify(), "idle");
  assert.equal(server.requests.length, 1);
  const r = server.requests[0];
  assert.equal(r.url, "https://herdlake.test/v1/ingest");
  assert.equal(r.headers.get("authorization"), `Bearer ${TOKEN}`);
  assert.equal(r.headers.get("content-type"), "application/json");
  assert.deepEqual(r.body, { v: 1, source: "app", db: "db-1", kind: "libsql", wake: true });
});

test("a job runs in one transaction and its rows come back in the next request", async () => {
  const { server, exec, session } = setup();
  exec.db.exec("CREATE TABLE t (x INTEGER)");
  server.job("j1", ["INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)", "SELECT x FROM t ORDER BY x"]);
  assert.equal(await session.notify(), "idle");
  assert.equal(exec.calls.length, 1);
  assert.equal(server.requests.length, 2);
  const second = server.requests[1].body;
  assert.equal(second.wake, undefined);
  assert.deepEqual(second.result, {
    job: "j1",
    results: [
      { columns: [], rows: [] },
      { columns: [], rows: [] },
      { columns: ["x"], rows: [[1], [2]] },
    ],
  });
});

test("a failing statement rolls back the job and reports the error cut to 1000 characters", async () => {
  const { server, exec, session } = setup();
  exec.db.exec("CREATE TABLE t (x INTEGER)");
  server.job("j1", ["INSERT INTO t VALUES (1)", "SELECT * FROM missing_table"]);
  await session.notify();
  assert.equal(exec.db.prepare("SELECT count(*) AS n FROM t").get()!.n, 0);
  const result = server.requests[1].body.result;
  assert.equal(result.job, "j1");
  assert.equal(result.results, undefined);
  assert.match(result.error, /missing_table/);

  const server2 = new FakeServer();
  const long: Executor = {
    kind: "d1",
    run: async () => {
      throw new Error("x".repeat(5000));
    },
  };
  const s2 = new Session(
    { url: "https://h.test", token: TOKEN, source: "a", db: "b", fetch: server2.fetch },
    long,
    { limitMs: 5000, holdMs: 50 },
  );
  server2.job("j2", ["SELECT 1"]);
  await s2.notify();
  assert.equal(server2.requests[1].body.result.error.length, 1000);
  assert.equal(server2.requests[1].body.kind, "d1");
});

test("notifies during a session set wake on the next request and start no second stream", async () => {
  const { server, exec, endpoint } = setup();
  let inflight = 0;
  let maxInflight = 0;
  const base = server.fetch;
  server.fetch = (async (a: any, b: any) => {
    inflight++;
    maxInflight = Math.max(maxInflight, inflight);
    try {
      return await base(a, b);
    } finally {
      inflight--;
    }
  }) as typeof fetch;
  const session = new Session({ ...endpoint, fetch: server.fetch }, exec, { limitMs: 5000, holdMs: 50 });
  let during: Promise<unknown> | undefined;
  exec.onRun = () => {
    during = session.notify();
  };
  server.job("j1", ["SELECT 1"]);
  const first = session.notify();
  assert.equal(session.active(), first);
  assert.equal(session.notify(), first);
  assert.equal(await first, "idle");
  assert.equal(during, first);
  assert.equal(maxInflight, 1);
  assert.equal(server.requests.length, 2);
  assert.equal(server.requests[0].body.wake, true);
  assert.equal(server.requests[1].body.wake, true);
  assert.ok(server.requests[1].body.result);
  assert.equal(session.active(), undefined);
});

test("idle ends the session; a notify after idle starts a new one", async () => {
  const { server, session } = setup();
  assert.equal(await session.notify(), "idle");
  assert.equal(session.active(), undefined);
  assert.equal(await session.sync(), "idle");
  assert.equal(server.requests.length, 2);
  assert.equal(server.requests[0].body.wake, true);
  assert.equal(server.requests[1].body.wake, true);
});

test("429 waits retry_after_ms and stops at the session limit", async () => {
  const { server, session } = setup();
  server.push({ status: 429, body: { error: "buffer full", retry_after_ms: 80 } });
  assert.equal(await session.notify(), "idle");
  assert.equal(server.requests.length, 2);
  assert.ok(server.requests[1].at - server.requests[0].at >= 70);
  assert.equal(server.requests[1].body.wake, true);

  const s = setup({ limitMs: 200 });
  for (let i = 0; i < 10; i++) s.server.push({ status: 429, body: { retry_after_ms: 1000 } });
  const t0 = Date.now();
  assert.equal(await s.session.notify(), "limit");
  assert.ok(Date.now() - t0 < 900);
  assert.equal(s.server.requests.length, 1);
});

test("a retry_at_ms reply ends the session as later", async () => {
  const { server, session } = setup();
  const at = Date.now() + 600_000;
  server.push({ status: 503, body: { error: "come back later", retry_at_ms: at } });
  assert.equal(await session.notify(), "later");
  assert.equal(session.retryAt(), at);
  assert.equal(server.requests.length, 1);
  // The next session starts clean.
  assert.equal(await session.notify(), "idle");
  assert.equal(session.retryAt(), undefined);
});

test("a plain 503 still fails the session", async () => {
  const { server, session } = setup();
  server.push({ status: 503, body: { error: "server is stopping" } });
  assert.equal(await session.notify(), "failed");
  assert.equal(session.retryAt(), undefined);
});

test("a network failure ends the session as failed and notify never rejects", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const { server, session } = setup({ limitMs: 400 });
  server.push({ throw: new TypeError(`fetch failed for ${TOKEN}`) });
  assert.equal(await session.notify(), "failed");
  // The server paces failing databases; the SDK sends a request for every wake.
  assert.equal(await session.notify(), "idle");
  assert.equal(server.requests.length, 2);

  const s5 = setup();
  s5.server.push({ status: 503 });
  assert.equal(await s5.session.notify(), "failed");

  const s4 = setup();
  s4.server.push({ status: 400, body: { error: "bad db" } });
  assert.equal(await s4.session.notify(), "failed");
  assert.equal(warn.mock.callCount(), 1);
  const line = String(warn.mock.calls[0].arguments.join(" "));
  assert.match(line, /400/);
  assert.ok(!line.includes(TOKEN));

  const sl = setup();
  sl.server.push({ status: 401, body: { error: "invalid push token" } });
  assert.equal(await sl.session.notify(), "failed");
  assert.ok(!String(warn.mock.calls[1].arguments.join(" ")).includes(TOKEN));
});

test("a job in flight at the limit finishes but its result is not sent", async () => {
  const { server, exec, session } = setup({ limitMs: 100 });
  exec.onRun = () => {};
  const slow: Executor = {
    kind: "libsql",
    run: async () => {
      await sleep(200);
      return [{ columns: [], rows: [] }];
    },
  };
  const s = new Session({ url: "https://h.test", token: TOKEN, source: "a", db: "b", fetch: server.fetch }, slow, {
    limitMs: 100,
    holdMs: 50,
  });
  server.job("j1", ["SELECT 1"]);
  assert.equal(await s.notify(), "limit");
  assert.equal(server.requests.length, 1);
  void session;
});

test("bigint and integral numbers serialize exactly; blobs are refused", () => {
  assert.equal(toWireValue(12n), 12);
  assert.equal(toWireValue(BigInt(Number.MAX_SAFE_INTEGER)), Number.MAX_SAFE_INTEGER);
  assert.equal(toWireValue(-BigInt(Number.MAX_SAFE_INTEGER)), -Number.MAX_SAFE_INTEGER);
  assert.throws(() => toWireValue(BigInt(Number.MAX_SAFE_INTEGER) + 1n));
  assert.throws(() => toWireValue(-BigInt(Number.MAX_SAFE_INTEGER) - 1n));
  assert.equal(toWireValue(true), 1);
  assert.equal(toWireValue(false), 0);
  assert.equal(toWireValue(7), 7);
  assert.equal(toWireValue(2.5), 2.5);
  assert.equal(toWireValue("a"), "a");
  assert.equal(toWireValue(null), null);
  assert.equal(toWireValue(undefined), null);
  assert.throws(() => toWireValue(new ArrayBuffer(2)), /unexpected blob in a Herdlake query result/);
  assert.throws(() => toWireValue(new Uint8Array(2)), /unexpected blob in a Herdlake query result/);
  assert.throws(() => toWireValue({}));
  assert.throws(() => toWireValue(Number.NaN));
  // Integral numbers go out as plain JSON integers.
  assert.equal(JSON.stringify([toWireValue(3), toWireValue(9007199254740991n)]), "[3,9007199254740991]");
});

function seedTriggers(exec: SqliteExecutor) {
  exec.db.exec(`
    CREATE TABLE t (x INTEGER);
    CREATE TRIGGER _herdlake_t_ins AFTER INSERT ON t BEGIN SELECT 1; END;
    CREATE TRIGGER "_herdlake_q""x" AFTER UPDATE ON t BEGIN SELECT 1; END;
    CREATE TRIGGER customer_trg AFTER DELETE ON t BEGIN SELECT 1; END;
    CREATE TRIGGER herdlake_other AFTER DELETE ON t BEGIN SELECT 1; END;
  `);
}

test("migrate pauses, drops only _herdlake_ triggers, runs the migration, resumes and wakes", async () => {
  const { server, exec, session } = setup();
  seedTriggers(exec);
  let seen: string[] = [];
  await session.migrate(async () => {
    seen = triggers(exec);
    exec.db.exec("ALTER TABLE t ADD COLUMN y TEXT");
  });
  assert.deepEqual(seen, ["customer_trg", "herdlake_other"]);
  assert.equal(exec.calls.length, 2);
  assert.match(exec.calls[0][0], /^SELECT name FROM sqlite_schema WHERE type = 'trigger' AND substr\(name, 1, 10\) = '_herdlake_'$/);
  assert.ok(exec.calls[1].some((s) => s === 'DROP TRIGGER IF EXISTS "_herdlake_q""""x"'.replace('""""', '""')));
  const b = server.requests.map((r) => r.body);
  assert.equal(b[0].op, "pause");
  assert.equal(b[1].op, "resume");
  assert.equal(b[2].op, undefined);
  assert.equal(b[2].wake, true);
  assert.equal(b.length, 3);

  // A failing migration still resumes and wakes, and the error reaches the caller.
  const s = setup();
  seedTriggers(s.exec);
  await assert.rejects(
    s.session.migrate(() => {
      throw new Error("migration broke");
    }),
    /migration broke/,
  );
  const ops = s.server.requests.map((r) => r.body.op ?? (r.body.wake ? "wake" : "?"));
  assert.deepEqual(ops, ["pause", "resume", "wake"]);
});

test("migrate still runs when the server is unreachable", async () => {
  const { server, exec, session } = setup();
  seedTriggers(exec);
  server.push({ throw: new TypeError("down") }, { throw: new TypeError("down") });
  let ran = false;
  await session.migrate(() => {
    ran = true;
  });
  assert.ok(ran);
  assert.deepEqual(triggers(exec), ["customer_trg", "herdlake_other"]);
});

test("jobs wait while migrate runs", async () => {
  const { server, exec, session } = setup();
  exec.db.exec("CREATE TABLE t (x INTEGER)");
  let started!: () => void;
  const fnStarted = new Promise<void>((r) => (started = r));
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  const m = session.migrate(async () => {
    started();
    await gate;
  });
  await fnStarted;
  const callsBefore = exec.calls.length;
  server.script.push({ job: { id: "j1", statements: ["INSERT INTO t VALUES (1)"] } });
  const n = session.notify();
  await sleep(150);
  assert.equal(server.requests.some((r) => r.body.wake === true && !r.body.op), true);
  assert.equal(exec.calls.length, callsBefore);
  release();
  await m;
  await n;
  assert.equal(exec.db.prepare("SELECT count(*) AS n FROM t").get()!.n, 1);
});

test("uninstall drops triggers only after the server confirms", async () => {
  const { server, exec, session } = setup();
  seedTriggers(exec);
  server.push({ status: 500 });
  await assert.rejects(
    session.uninstall(),
    new Error("herdlake: the server did not confirm the uninstall; nothing was removed"),
  );
  assert.equal(triggers(exec).length, 4);
  assert.equal(server.requests[0].body.op, "uninstall");

  server.push({ ok: true });
  await session.uninstall();
  assert.deepEqual(triggers(exec), ["customer_trg", "herdlake_other"]);
  assert.equal(await session.control("pause"), true);
  server.push({ status: 401 });
  assert.equal(await session.control("pause"), false);
  server.push({ throw: new Error("net") });
  assert.equal(await session.control("resume"), false);
});

test("uninstallStatements builds the two local steps", () => {
  assert.equal(uninstallStatements().length, 1);
  assert.deepEqual(uninstallStatements(["a", 'b"c']), [
    'DROP TRIGGER IF EXISTS "a"',
    'DROP TRIGGER IF EXISTS "b""c"',
  ]);
});

test("wire fixture from the Rust tests parses and serializes the same", () => {
  const fx = JSON.parse(
    readFileSync(
      new URL("../../../crates/herdlake-sources/tests/fixtures/wire.json", import.meta.url),
      "utf8",
    ),
  );
  assert.equal(fx.requests.length, 5);
  for (const raw of fx.requests) {
    const parsed = parseIngestRequest(raw);
    assert.deepEqual(buildRequest(parsed), raw);
    assert.equal(JSON.stringify(buildRequest(parsed)), JSON.stringify(raw));
  }
  const replies = fx.replies.map(parseReply);
  assert.deepEqual(replies[0], {
    job: { id: "9f2c-18", statements: ["SELECT 1", "SELECT seq FROM _herdlake_changes"] },
  });
  assert.deepEqual(replies[1], { idle: true });
  assert.deepEqual(replies[2], { ok: true });
  assert.deepEqual(fx.replies, replies);
  assert.throws(() => parseReply({ nope: 1 }));
  assert.throws(() => parseIngestRequest({ v: 2 }));
  const w: WireRows = fx.requests[0].result.results[0];
  assert.deepEqual(w.rows[0], [3, '{"a":1}']);
});

test("exclusive, migrate and uninstall called inside an exclusive section throw before any request", { timeout: 3000 }, async () => {
  const { server, session } = setup();
  await assert.rejects(session.exclusive(() => session.exclusive(() => 1)), /cannot be called from inside/);
  await assert.rejects(
    session.migrate(async () => {
      await session.uninstall();
    }),
    /cannot be called from inside/,
  );
  await assert.rejects(
    session.migrate(async () => {
      await session.migrate(() => {});
    }),
    /cannot be called from inside/,
  );
  // Only the outer migrates talked to the server: pause and resume each, no uninstall, no nested pause.
  const ops = server.requests.map((r) => r.body.op ?? (r.body.wake ? "wake" : "?"));
  assert.deepEqual(ops, ["pause", "resume", "wake", "pause", "resume", "wake"]);
  assert.equal(await session.exclusive(() => 5), 5);
});

test("a callback that runs after its exclusive section ended is not a reentrant call", async () => {
  const { session } = setup();
  let late!: () => Promise<number>;
  await session.exclusive(() => {
    late = async () => {
      await sleep(20);
      return session.exclusive(() => 7);
    };
  });
  assert.equal(await late(), 7);
  let pending: Promise<number> | undefined;
  await session.exclusive(() => {
    pending = sleep(20).then(() => session.exclusive(() => 8));
  });
  assert.equal(await pending, 8);
});

test("a job waiting on the lock is bounded by the session limit", { timeout: 3000 }, async () => {
  const { server, exec, session } = setup({ limitMs: 300 });
  // The pause fails, which migrate tolerates; then fn awaits the session whose job waits for fn.
  server.push({ throw: new TypeError("down") });
  server.job("j1", ["SELECT 1"]);
  let outcome: unknown;
  await session.migrate(async () => {
    outcome = await session.notify();
  });
  assert.equal(outcome, "limit");
  assert.ok(!exec.calls.some((c) => c[0] === "SELECT 1"));
});

test("lone surrogates in an error message are replaced", async () => {
  const server = new FakeServer();
  const ex: Executor = {
    kind: "d1",
    run: async () => {
      throw new Error("bad \ud800 text");
    },
  };
  const s = new Session({ url: "https://h.test", token: TOKEN, source: "a", db: "b", fetch: server.fetch }, ex, {
    limitMs: 5000,
    holdMs: 50,
  });
  server.job("j", ["SELECT 1"]);
  await s.notify();
  assert.equal(server.requests[1].body.result.error, "bad \ufffd text");
});

test("the error cut never splits a surrogate pair", async () => {
  const server = new FakeServer();
  const msg = "a".repeat(999) + "\u{1F600}" + "tail";
  const ex: Executor = {
    kind: "d1",
    run: async () => {
      throw new Error(msg);
    },
  };
  const s = new Session({ url: "https://h.test", token: TOKEN, source: "a", db: "b", fetch: server.fetch }, ex, {
    limitMs: 5000,
    holdMs: 50,
  });
  server.job("j", ["SELECT 1"]);
  await s.notify();
  const err: string = server.requests[1].body.result.error;
  assert.equal(err, "a".repeat(999) + "\u{1F600}");
  assert.ok(err.isWellFormed());
});

test("a notify after the last idle reply with the deadline passed ends as limit", async (t) => {
  let joined = 0;
  for (let n = 0; n < 2; n++) {
    const { server } = setup({ limitMs: 5000 });
    let expired = false;
    t.mock.method(Date, "now", (() => {
      const real = Date.now.bind(Date);
      return () => real() + (expired ? 1e7 : 0);
    })());
    const base = server.fetch;
    let p1: Promise<unknown> | undefined;
    let fired = false;
    const f = (async (a: any, b: any) => {
      const r = await base(a, b);
      return new Proxy(r, {
        get(target, prop) {
          if (prop === "json") {
            return async () => {
              const v = await target.json();
              if (fired) return v;
              fired = true;
              expired = true;
              let chain: Promise<void> = Promise.resolve();
              for (let i = 0; i < n; i++) chain = chain.then(() => {});
              void chain.then(() => {
                p1 = s2.notify();
              });
              return v;
            };
          }
          const v = Reflect.get(target, prop);
          return typeof v === "function" ? v.bind(target) : v;
        },
      });
    }) as typeof fetch;
    const s2 = new Session({ url: "https://h.test", token: TOKEN, source: "a", db: "b", fetch: f }, new SqliteExecutor(), {
      limitMs: 5000,
      holdMs: 50,
    });
    const p0 = s2.notify();
    const out = await p0;
    await sleep(5);
    if (p1 === p0) {
      joined++;
      assert.equal(out, "limit", `n=${n}`);
    }
    t.mock.restoreAll();
  }
  assert.equal(joined, 2);
});

test("handles refuse a plain http endpoint except on loopback, at creation only", async () => {
  const exec = new SqliteExecutor();
  const make = (url: string) =>
    new Session({ url, token: TOKEN, source: "a", db: "b", fetch: new FakeServer().fetch }, exec, { limitMs: 1000 });
  for (const url of ["http://herdlake.example.com", "http://10.0.0.5:8080", "ftp://herdlake.test", "not a url"]) {
    assert.throws(() => make(url), /herdlake: the endpoint url/, url);
  }
  for (const url of ["https://herdlake.example.com", "http://127.0.0.1:8080", "http://localhost:8080", "http://[::1]:8080"]) {
    const s = make(url);
    // A working handle never throws afterwards.
    assert.equal(await s.notify(), "idle", url);
  }
  // The message does not echo the url, which may carry credentials.
  try {
    make("http://user:pw@example.com");
    assert.fail("expected a throw");
  } catch (e) {
    assert.ok(!String(e).includes("pw@"), String(e));
  }
});
