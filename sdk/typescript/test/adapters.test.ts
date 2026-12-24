import { test } from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { UninstallNotConfirmed, d1, durableObject, libsql, wakeAll } from "../src/index.ts";
import { FakeServer, sleep } from "./fake-server.ts";

const TOKEN = "adapter-token-0123456789";
let dbCounter = 0;

/** A database name no other test uses: D1 sessions are shared per isolate. */
function uniqueDb(prefix: string): string {
  return `${prefix}-${++dbCounter}-${Date.now()}`;
}

function endpoint(server: FakeServer, db: string) {
  return { url: "https://herdlake.test", token: TOKEN, source: "app", db, fetch: server.fetch };
}

// ---------------------------------------------------------------- fake D1

/** A D1 prepared statement over node:sqlite. Its private field makes a Proxy in its place fail, as the real binding does. */
class FakeStatement {
  #sql: string;
  #db: DatabaseSync;
  #params: unknown[];

  constructor(db: DatabaseSync, sql: string, params: unknown[] = []) {
    this.#db = db;
    this.#sql = sql;
    this.#params = params;
  }

  static check(s: unknown): FakeStatement {
    if (!(s instanceof FakeStatement)) throw new TypeError("not a prepared statement");
    void s.#sql; // throws on a Proxy
    return s;
  }

  bind(...values: unknown[]): FakeStatement {
    return new FakeStatement(this.#db, this.#sql, values);
  }

  execute(): { results: Record<string, unknown>[]; meta: { changed_db: boolean; changes: number } } {
    const before = (this.#db.prepare("SELECT total_changes() AS n").get() as { n: number }).n;
    const st = this.#db.prepare(this.#sql);
    let results: Record<string, unknown>[] = [];
    if (st.columns().length > 0) results = st.all(...(this.#params as any[])) as Record<string, unknown>[];
    else st.run(...(this.#params as any[]));
    const after = (this.#db.prepare("SELECT total_changes() AS n").get() as { n: number }).n;
    return { results, meta: { changed_db: after > before, changes: after - before } };
  }

  async run() {
    return this.execute();
  }
  async all() {
    return this.execute();
  }
  async first() {
    return this.execute().results[0] ?? null;
  }
  async raw() {
    return this.execute().results.map((r) => Object.values(r));
  }
}

class FakeD1 {
  sqlite = new DatabaseSync(":memory:");
  batches = 0;
  label = "fake-d1";

  prepare(sql: string): FakeStatement {
    return new FakeStatement(this.sqlite, sql);
  }

  async batch(statements: unknown[]) {
    this.batches++;
    const checked = statements.map((s) => FakeStatement.check(s));
    this.sqlite.exec("BEGIN");
    try {
      const out = checked.map((s) => s.execute());
      this.sqlite.exec("COMMIT");
      return out;
    } catch (e) {
      this.sqlite.exec("ROLLBACK");
      throw e;
    }
  }

  async exec(sql: string) {
    this.sqlite.exec(sql);
    return { count: 1, duration: 0 };
  }

  withSession() {
    return {
      prepare: (sql: string) => this.prepare(sql),
      batch: (s: unknown[]) => this.batch(s),
      getBookmark: () => "bookmark-1",
    };
  }
}

function waitUntilSpy() {
  const promises: Promise<unknown>[] = [];
  return {
    promises,
    ctx: { waitUntil: (p: Promise<unknown>) => void promises.push(p) },
    settled: () => Promise.all(promises),
  };
}

test("d1 wrapper notifies after writes and not after a plain select", async () => {
  const server = new FakeServer();
  const binding = new FakeD1();
  binding.sqlite.exec("CREATE TABLE t (x INTEGER, y TEXT)");
  const spy = waitUntilSpy();
  const h = d1(binding as any, spy.ctx, endpoint(server, uniqueDb("d1")));
  const db = h.db as any;

  await db.prepare("SELECT * FROM t").all();
  await db.prepare("  /* note */ -- line\n select 1 AS one").first();
  await db.prepare("WITH a AS (SELECT 1) SELECT * FROM a").raw();
  await db.prepare("PRAGMA table_info(t)").raw();
  await db.prepare("explain select 1").first();
  await db.prepare("UPDATE t SET x = 1 WHERE 0").run();
  await db.batch([db.prepare("SELECT 1"), db.prepare("SELECT 2")]);
  assert.equal(spy.promises.length, 0, "no notify after reads or a run that changed nothing");

  await db.prepare("INSERT INTO t VALUES (?, ?)").bind(1, "a").run();
  assert.equal(spy.promises.length, 1, "run with changed_db");
  await db.prepare("INSERT INTO t VALUES (2, 'b')").all();
  assert.equal(spy.promises.length, 2, "all with changed_db");
  await db.prepare("/* c */ INSERT INTO t VALUES (3, 'c') RETURNING x").first();
  assert.equal(spy.promises.length, 3, "first on a write");
  await db.prepare("DELETE FROM t WHERE x = 3 RETURNING x").raw();
  assert.equal(spy.promises.length, 4, "raw on a write");
  await db.batch([db.prepare("SELECT 1"), db.prepare("INSERT INTO t VALUES (4, 'd')")]);
  assert.equal(spy.promises.length, 5, "batch with a change");
  await db.exec("CREATE TABLE u (z INTEGER)");
  assert.equal(spy.promises.length, 6, "exec");
  const s = db.withSession("first-primary");
  assert.equal(s.getBookmark(), "bookmark-1");
  await s.prepare("SELECT 1").all();
  assert.equal(spy.promises.length, 6);
  await s.batch([s.prepare("INSERT INTO u VALUES (1)")]);
  assert.equal(spy.promises.length, 7, "a session's batch");
  await s.prepare("INSERT INTO u VALUES (2)").run();
  assert.equal(spy.promises.length, 8, "a session's run");
  assert.equal(db.label, "fake-d1", "other properties pass through");
  assert.equal(binding.sqlite.prepare("SELECT count(*) AS n FROM t").get()!.n, 3);
  await spy.settled();

  // The executor batches on the raw binding and returns rows by first-row keys.
  server.job("j1", ["SELECT x, y FROM t ORDER BY x", "SELECT x FROM t WHERE 0", "INSERT INTO u VALUES (9)"]);
  assert.equal(await h.sync(), "idle");
  const result = server.requests.at(-1)!.body.result;
  assert.deepEqual(result, {
    job: "j1",
    results: [
      { columns: ["x", "y"], rows: [[1, "a"], [2, "b"], [4, "d"]] },
      { columns: [], rows: [] },
      { columns: [], rows: [] },
    ],
  });
});

test("d1 handles of one database share a session inside an isolate and register with every waitUntil", async () => {
  const server = new FakeServer();
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  server.push(async () => {
    await gate;
    return { idle: true };
  });
  const name = uniqueDb("shared");
  const a = waitUntilSpy();
  const b = waitUntilSpy();
  const h1 = d1(new FakeD1() as any, a.ctx, endpoint(server, name));
  const h2 = d1(new FakeD1() as any, b.ctx, endpoint(server, name));
  h1.notify();
  h2.notify();
  assert.equal(a.promises.length, 1);
  assert.equal(b.promises.length, 1);
  assert.equal(a.promises[0], b.promises[0], "the same session is handed to both requests");

  const other = waitUntilSpy();
  const h3 = d1(new FakeD1() as any, other.ctx, endpoint(server, uniqueDb("other")));
  h3.notify();
  assert.notEqual(other.promises[0], a.promises[0], "another database has its own session");

  await sleep(20);
  release();
  await Promise.all([a.settled(), b.settled(), other.settled()]);
  const streams = server.requests.filter((r) => r.body.db === name);
  assert.ok(streams.length >= 1 && streams.length <= 2, `one stream for ${name}: ${streams.length}`);
});

// ---------------------------------------------------------------- fake Durable Object

class FakeCursor {
  columnNames: string[];
  #rows: unknown[][];
  constructor(columns: string[], rows: unknown[][]) {
    this.columnNames = columns;
    this.#rows = rows;
  }
  *raw() {
    yield* this.#rows;
  }
  toArray() {
    return this.#rows.map((r) => Object.fromEntries(this.columnNames.map((c, i) => [c, r[i]])));
  }
}

class FakeSql {
  sqlite = new DatabaseSync(":memory:");
  execs = 0;
  exec(query: string, ...bindings: unknown[]) {
    if (!(this instanceof FakeSql)) throw new TypeError("Illegal invocation");
    this.execs++;
    const st = this.sqlite.prepare(query);
    const columns = st.columns().map((c) => c.name);
    if (columns.length === 0) {
      st.run(...(bindings as any[]));
      return new FakeCursor([], []);
    }
    const rows = (st.all(...(bindings as any[])) as Record<string, unknown>[]).map((r) =>
      columns.map((c) => r[c]),
    );
    return new FakeCursor(columns, rows);
  }
  get databaseSize() {
    if (!(this instanceof FakeSql)) throw new TypeError("Illegal invocation");
    return 4096;
  }
}

class FakeStorage {
  sql = new FakeSql();
  kv = new Map<string, unknown>();
  alarmAt: number | null = null;
  setAlarmCalls: number[] = [];
  failSetAlarm = false;
  failGet = false;

  transactionSync<T>(fn: () => T): T {
    this.sql.sqlite.exec("BEGIN");
    try {
      const out = fn();
      this.sql.sqlite.exec("COMMIT");
      return out;
    } catch (e) {
      this.sql.sqlite.exec("ROLLBACK");
      throw e;
    }
  }
  async get(key: string) {
    if (this.failGet) throw new Error("storage is broken");
    return this.kv.get(key);
  }
  async put(key: string, value: unknown) {
    this.kv.set(key, value);
  }
  async delete(key: string) {
    return this.kv.delete(key);
  }
  async getAlarm() {
    return this.alarmAt;
  }
  async setAlarm(at: number) {
    this.setAlarmCalls.push(at);
    if (this.failSetAlarm) throw new Error("no alarm handler");
    this.alarmAt = at;
  }
}

function fakeState(id = "room-1") {
  const waits: Promise<unknown>[] = [];
  return {
    id: { toString: () => id },
    storage: new FakeStorage(),
    waitUntil: (p: Promise<unknown>) => void waits.push(p),
    waits,
  };
}

test("durable object sets its alarm only when none exists, and alarm() retries then clears its key", async () => {
  const server = new FakeServer();
  let down = true;
  const answer = () => (down ? { status: 500 } : { idle: true as const });
  const fetchFn = server.fetch;
  server.fetch = (async (input: any, init: any) => {
    server.script.push(answer() as any);
    return fetchFn(input, init);
  }) as typeof fetch;
  const state = fakeState("abc");
  const { db: _db, ...rest } = endpoint(server, "unused");
  const before = Date.now();
  const h = durableObject(state as any, { ...rest, fetch: server.fetch });

  // The constructor's notify fails: one attempt, alarm in 5 s.
  assert.equal(await h.sync(), "failed");
  assert.equal(server.requests[0].body.db, "abc", "db defaults to the object id");
  assert.equal(server.requests[0].body.kind, "do");
  assert.equal(state.storage.kv.get("herdlake:retry"), 1);
  assert.equal(state.storage.setAlarmCalls.length, 1);
  const first = state.storage.alarmAt!;
  assert.ok(first >= before + 5000 && first <= Date.now() + 5000, `alarm at +5 s: ${first - before}`);

  // A pending alarm is left alone.
  assert.equal(await h.sync(), "failed");
  assert.equal(state.storage.kv.get("herdlake:retry"), 2);
  assert.equal(state.storage.setAlarmCalls.length, 1);
  assert.equal(state.storage.alarmAt, first);

  // The alarm fires (and is gone): it retries and sets the next one at 5 s x 2^2.
  state.storage.alarmAt = null;
  const t0 = Date.now();
  await h.alarm();
  assert.equal(state.storage.kv.get("herdlake:retry"), 3);
  assert.equal(state.storage.setAlarmCalls.length, 2);
  assert.ok(state.storage.alarmAt! >= t0 + 20000 && state.storage.alarmAt! <= Date.now() + 20000);

  // Capped at 5 minutes.
  state.storage.kv.set("herdlake:retry", 20);
  state.storage.alarmAt = null;
  const t1 = Date.now();
  await h.alarm();
  assert.ok(state.storage.alarmAt! >= t1 + 300000 && state.storage.alarmAt! <= Date.now() + 300000);

  // Up again: the alarm syncs and the key goes.
  down = false;
  state.storage.alarmAt = null;
  await h.alarm();
  assert.equal(state.storage.kv.has("herdlake:retry"), false);
  assert.equal(state.storage.setAlarmCalls.length, 3);

  // Without the key, alarm() sends nothing.
  const sent = server.requests.length;
  await h.alarm();
  assert.equal(server.requests.length, sent);

  // A customer's alarm is never moved.
  down = true;
  const customer = Date.now() + 3_600_000;
  state.storage.alarmAt = customer;
  assert.equal(await h.sync(), "failed");
  assert.equal(state.storage.alarmAt, customer);
  assert.equal(state.storage.setAlarmCalls.length, 3);
  await Promise.all(state.waits);
});

test("a later outcome sets the alarm to the time asked without counting a failure", async () => {
  const server = new FakeServer();
  const at = Date.now() + 600_000;
  server.push({ status: 503, body: { error: "come back later", retry_at_ms: at } });
  const state = fakeState("later");
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, { ...rest, fetch: server.fetch });
  assert.equal(await h.sync(), "later");
  await Promise.all(state.waits);
  assert.equal(state.storage.kv.get("herdlake:retry"), undefined);
  assert.equal(state.storage.alarmAt, at);

  // A pending alarm, later or earlier, is left alone.
  for (const pending of [at + 1000, Date.now() + 1000]) {
    state.storage.alarmAt = pending;
    server.push({ status: 503, body: { retry_at_ms: at } });
    assert.equal(await h.sync(), "later");
    assert.equal(state.storage.alarmAt, pending);
  }
});

test("inside a running alarm, getAlarm() returning that alarm counts as no alarm", async () => {
  const server = new FakeServer();
  const state = fakeState();
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");
  // The handler runs: the platform may still report the alarm being run, a time already past.
  state.storage.kv.set("herdlake:retry", 1);
  state.storage.alarmAt = Date.now() - 1;
  server.push({ status: 503 });
  const t0 = Date.now();
  await h.alarm();
  assert.equal(state.storage.kv.get("herdlake:retry"), 2);
  assert.equal(state.storage.setAlarmCalls.length, 1, "the next retry is scheduled");
  assert.ok(state.storage.alarmAt! >= t0 + 10000, "at 5 s x 2");
  await Promise.all(state.waits);
});

test("an uninstalled object stays uninstalled across a new instance until its next write", async () => {
  const server = new FakeServer();
  const state = fakeState("room-9");
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");
  await h.uninstall();
  assert.ok(state.storage.kv.has("herdlake:uninstalled"), "the marker is persisted");

  // Evicted: a new instance on the same storage sends nothing at construction, nor from an alarm.
  const sent = server.requests.length;
  const again = durableObject(state as any, rest);
  await Promise.all(state.waits);
  await sleep(10);
  await again.alarm();
  assert.equal(server.requests.length, sent, "a new instance does not reconnect an uninstalled object");

  // A write reconnects: it wakes the server and the marker goes.
  state.storage.sql.exec("CREATE TABLE t (x INTEGER)");
  again.sql.exec("INSERT INTO t VALUES (1)");
  await Promise.all(state.waits);
  assert.equal(server.requests.length, sent + 1);
  assert.equal(server.requests.at(-1)!.body.wake, true);
  assert.equal(state.storage.kv.has("herdlake:uninstalled"), false);

  // The next instance wakes at construction again.
  durableObject(state as any, rest);
  await Promise.all(state.waits);
  await sleep(10);
  assert.equal(server.requests.length, sent + 2);
});

test("uninstall persists its marker before asking the server, and clears it when the server refuses", async () => {
  const server = new FakeServer();
  const state = fakeState("room-10");
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");

  // Refused: the marker was there while the server worked on it, and is gone afterwards.
  let markedDuringRequest: boolean | undefined;
  server.push((rec) => {
    markedDuringRequest = state.storage.kv.has("herdlake:uninstalled");
    assert.equal(rec.body.op, "uninstall");
    return { status: 503, body: { error: "uninstall did not complete, retry" } };
  });
  await assert.rejects(h.uninstall(), (e: Error) => e instanceof UninstallNotConfirmed);
  assert.equal(markedDuringRequest, true, "the marker is written before the server is asked");
  assert.equal(state.storage.kv.has("herdlake:uninstalled"), false, "a refused uninstall leaves no marker");

  // Confirmed: an eviction during the request finds the marker, and it stays.
  server.push((rec) => {
    markedDuringRequest = state.storage.kv.has("herdlake:uninstalled");
    return { ok: true };
  });
  await h.uninstall();
  assert.equal(markedDuringRequest, true);
  assert.ok(state.storage.kv.has("herdlake:uninstalled"));
});

test("an uninstall called inside migrate fails before writing its marker", async () => {
  const server = new FakeServer();
  const state = fakeState("room-11");
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");
  await h.migrate(async () => {
    await assert.rejects(h.uninstall(), /cannot be called from inside an exclusive section/);
    assert.equal(state.storage.kv.has("herdlake:uninstalled"), false, "no marker inside migrate");
  });
  assert.equal(state.storage.kv.has("herdlake:uninstalled"), false, "no marker after migrate");
  assert.equal(server.requests.filter((r) => r.body.op === "uninstall").length, 0);
});

test("a setAlarm that throws is swallowed", async (t) => {
  const unhandled: unknown[] = [];
  const onUnhandled = (e: unknown) => unhandled.push(e);
  process.on("unhandledRejection", onUnhandled);
  t.after(() => process.off("unhandledRejection", onUnhandled));

  const server = new FakeServer();
  server.push({ status: 500 }, { status: 500 });
  const state = fakeState();
  state.storage.failSetAlarm = true;
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "failed");
  assert.equal(state.storage.setAlarmCalls.length, 1);
  assert.equal(state.storage.kv.get("herdlake:retry"), 1);
  // The next failure tries again, since no alarm was set.
  assert.equal(await h.sync(), "failed");
  assert.equal(state.storage.setAlarmCalls.length, 2);
  assert.equal(state.storage.kv.get("herdlake:retry"), 2);
  await Promise.all(state.waits);
  await sleep(10);
  assert.deepEqual(unhandled, []);
});

test("the durable object sql wrapper notifies on writes", async () => {
  const server = new FakeServer();
  const state = fakeState();
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(state.waits.length, 1, "the constructor notifies once");
  await h.sync();
  const base = state.waits.length;

  h.sql.exec("CREATE TABLE t (x INTEGER)");
  assert.equal(state.waits.length, base + 1, "DDL notifies");
  h.sql.exec("INSERT INTO t VALUES (?)", 1);
  assert.equal(state.waits.length, base + 2, "insert notifies");
  const rows = [...h.sql.exec("SELECT x FROM t").raw()];
  assert.deepEqual(rows, [[1]]);
  h.sql.exec(" -- comment\n PRAGMA table_info(t)");
  assert.equal(state.waits.length, base + 2, "reads do not notify");
  assert.equal(h.sql.databaseSize, 4096, "other properties pass through");
  assert.throws(() => h.sql.exec("INSERT INTO missing VALUES (1)"));
  assert.equal(state.waits.length, base + 3, "a failed write still wakes (it may have run in part)");
  await Promise.all(state.waits);

  // The executor runs a job in one storage transaction with raw rows.
  server.job("j1", ["INSERT INTO t VALUES (2)", "SELECT x, 'k' AS k FROM t ORDER BY x"]);
  assert.equal(await h.sync(), "idle");
  assert.deepEqual(server.requests.at(-1)!.body.result, {
    job: "j1",
    results: [
      { columns: [], rows: [] },
      { columns: ["x", "k"], rows: [[1, "k"], [2, "k"]] },
    ],
  });
  server.job("j2", ["INSERT INTO t VALUES (3)", "SELECT * FROM missing"]);
  await h.sync();
  assert.match(server.requests.at(-1)!.body.result.error, /missing/);
  assert.equal(state.storage.sql.sqlite.prepare("SELECT count(*) AS n FROM t").get()!.n, 2, "rolled back");
});

test("durable object migrate records its outcome and uninstall clears the retry key", async () => {
  const server = new FakeServer();
  const state = fakeState();
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");
  state.storage.sql.exec("CREATE TABLE t (x INTEGER, y INTEGER)");

  // The server goes away during the migration: the migration runs, the failure is counted and an alarm set.
  server.push({ throw: new Error("down") }, { throw: new Error("down") }, { throw: new Error("down") }, { throw: new Error("down") });
  await h.migrate(() => {
    state.storage.sql.exec("ALTER TABLE t DROP COLUMN y");
  });
  assert.equal(state.storage.kv.get("herdlake:retry"), 1);
  assert.ok(state.storage.alarmAt !== null);

  await h.uninstall();
  assert.equal(state.storage.kv.has("herdlake:retry"), false);
  const sent = server.requests.length;
  await h.alarm();
  assert.equal(server.requests.length, sent, "the alarm does not reconnect an uninstalled object");
  await Promise.all(state.waits);
});

// ---------------------------------------------------------------- libSQL

test("libsql wrapper notifies after execute, write batch and commit, not after rollback", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "herdlake-test-sdk-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const raw = createClient({ url: `file:${join(dir, "a.db")}` });
  t.after(() => raw.close());
  const server = new FakeServer();
  const waits: Promise<unknown>[] = [];
  const h = libsql(raw, { ...endpoint(server, "lib"), waitUntil: (p) => void waits.push(p) });
  const c = h.client;

  await c.execute("CREATE TABLE t (x INTEGER, y TEXT)");
  assert.equal(waits.length, 0, "DDL reports no affected rows");
  await c.execute({ sql: "INSERT INTO t VALUES (?, ?)", args: [1, "a"] });
  assert.equal(waits.length, 1, "execute with affected rows");
  await c.execute("SELECT * FROM t");
  await c.execute("UPDATE t SET x = 5 WHERE 0");
  assert.equal(waits.length, 1);
  await c.batch(["SELECT 1", "SELECT 2"], "read");
  assert.equal(waits.length, 1, "a read batch");
  await c.batch(["INSERT INTO t VALUES (2, 'b')"], "write");
  assert.equal(waits.length, 2, "a write batch");
  await c.batch(["SELECT 1"]);
  assert.equal(waits.length, 3, "a batch in the default mode");
  await c.executeMultiple("INSERT INTO t VALUES (3, 'c'); INSERT INTO t VALUES (4, 'd');");
  assert.equal(waits.length, 4, "executeMultiple");

  const rolled = await c.transaction("write");
  await rolled.execute("INSERT INTO t VALUES (100, 'no')");
  await rolled.rollback();
  rolled.close();
  assert.equal(waits.length, 4, "rollback");
  const tx = await c.transaction("write");
  await tx.execute("INSERT INTO t VALUES (5, 'e')");
  assert.equal(waits.length, 4, "not before commit");
  await tx.commit();
  assert.equal(waits.length, 5, "commit");
  tx.close();
  assert.equal(c.closed, false, "other properties pass through");
  await Promise.all(waits);

  // The executor uses a write batch with values by index.
  server.job("j1", ["INSERT INTO t VALUES (6, 'f')", "SELECT x, y, NULL AS z, 1.5 AS r FROM t WHERE x <= 2 ORDER BY x"]);
  assert.equal(await h.sync(), "idle");
  assert.deepEqual(server.requests.at(-1)!.body.result, {
    job: "j1",
    results: [
      { columns: [], rows: [] },
      { columns: ["x", "y", "z", "r"], rows: [[1, "a", null, 1.5], [2, "b", null, 1.5]] },
    ],
  });
  const n = await raw.execute("SELECT count(*) AS n FROM t");
  assert.equal(n.rows[0][0], 6);
});

// ---------------------------------------------------------------- wakeAll

test("wakeAll calls every stub with bounded concurrency and reports failures", async () => {
  let inflight = 0;
  let peak = 0;
  const called: string[] = [];
  const ns = {
    idFromName: (name: string) => ({ toString: () => `id:${name}` }),
    get: (id: { toString(): string }) => ({
      async herdlakeWake() {
        inflight++;
        peak = Math.max(peak, inflight);
        await sleep(15);
        inflight--;
        called.push(id.toString());
        if (id.toString().endsWith("bad")) throw new Error("object failed");
        return "idle";
      },
    }),
  };
  const ids: ({ toString(): string } | string)[] = [];
  for (let i = 0; i < 10; i++) ids.push(`room${i}`);
  ids.push("bad");
  ids.push({ toString: () => "raw-id" });
  const out = await wakeAll(ns as any, ids as any, { concurrency: 3 });
  assert.equal(peak, 3);
  assert.equal(called.length, 12);
  assert.ok(called.includes("id:room0") && called.includes("raw-id"));
  assert.equal(out.woken, 11);
  assert.deepEqual(out.failed, [{ id: "bad", error: "object failed" }]);

  // A custom call, and the default concurrency of 16.
  peak = 0;
  const many = Array.from({ length: 40 }, (_, i) => `n${i}`);
  const seen: unknown[] = [];
  const out2 = await wakeAll(ns as any, many, {
    call: async (stub: any) => {
      seen.push(stub);
      return stub.herdlakeWake();
    },
  });
  assert.equal(out2.woken, 40);
  assert.equal(seen.length, 40);
  assert.equal(peak, 16);
  assert.deepEqual(await wakeAll(ns as any, []), { woken: 0, failed: [] });
});

// ---------------------------------------------------------------- failures

test("a failing server never makes a wrapped write fail", async (t) => {
  const unhandled: unknown[] = [];
  const onUnhandled = (e: unknown) => unhandled.push(e);
  process.on("unhandledRejection", onUnhandled);
  t.after(() => process.off("unhandledRejection", onUnhandled));
  const warn = console.warn;
  console.warn = () => {};
  t.after(() => (console.warn = warn));

  const throwingFetch = (() => {
    throw new Error("network down");
  }) as unknown as typeof fetch;
  const base = { url: "https://herdlake.test", token: TOKEN, source: "app", fetch: throwingFetch };

  // D1: fetch throws synchronously and waitUntil throws.
  const binding = new FakeD1();
  binding.sqlite.exec("CREATE TABLE t (x INTEGER)");
  const h = d1(binding as any, { waitUntil: () => { throw new Error("waitUntil broke"); } }, { ...base, db: uniqueDb("fail") });
  const r = await (h.db as any).prepare("INSERT INTO t VALUES (1)").run();
  assert.equal(r.meta.changed_db, true);
  await (h.db as any).exec("INSERT INTO t VALUES (2)");
  await (h.db as any).batch([(h.db as any).prepare("INSERT INTO t VALUES (3)")]);
  assert.equal(await h.sync(), "failed");

  // D1: the server answers 500 and garbage.
  const bad = new FakeServer();
  bad.push({ status: 500, body: { error: `nope ${TOKEN}` } }, { status: 200, body: "not json" as any });
  const h2 = d1(binding as any, { waitUntil: () => {} }, { ...endpoint(bad, uniqueDb("fail")) });
  await (h2.db as any).prepare("INSERT INTO t VALUES (4)").run();
  assert.equal(await h2.sync(), "failed");

  // Durable Object: fetch fails and its storage is broken.
  const state = fakeState();
  state.storage.failGet = true;
  const hd = durableObject(state as any, base);
  hd.sql.exec("CREATE TABLE t (x INTEGER)");
  hd.sql.exec("INSERT INTO t VALUES (1)");
  assert.equal(await hd.sync(), "failed");
  await hd.alarm();

  // libSQL: fetch fails and waitUntil throws.
  const dir = mkdtempSync(join(tmpdir(), "herdlake-test-sdk-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const raw = createClient({ url: `file:${join(dir, "b.db")}` });
  t.after(() => raw.close());
  const hl = libsql(raw, { ...base, db: "lib", waitUntil: () => { throw new Error("broke"); } });
  await hl.client.execute("CREATE TABLE t (x INTEGER)");
  await hl.client.execute("INSERT INTO t VALUES (1)");
  await hl.client.batch(["INSERT INTO t VALUES (2)"], "write");
  const tx = await hl.client.transaction("write");
  await tx.execute("INSERT INTO t VALUES (3)");
  await tx.commit();
  tx.close();
  assert.equal(await hl.sync(), "failed");
  assert.equal((await raw.execute("SELECT count(*) FROM t")).rows[0][0], 3);

  await sleep(20);
  assert.deepEqual(unhandled, []);
});

test("a durable object session in flight at uninstall leaves no retry key or alarm behind", async () => {
  const server = new FakeServer();
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  server.push(async () => {
    await gate;
    return { status: 500 };
  });
  const state = fakeState();
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  await sleep(10);
  await h.uninstall();
  release();
  await Promise.all(state.waits);
  await sleep(10);
  assert.equal(state.storage.kv.has("herdlake:retry"), false, "no retry key after uninstall");
  assert.equal(state.storage.setAlarmCalls.length, 0, "no alarm after uninstall");
  const sent = server.requests.length;
  await h.alarm();
  assert.equal(server.requests.length, sent);

  // A write after the uninstall reconnects, and its failures retry again.
  server.push({ status: 500 });
  state.storage.sql.exec("CREATE TABLE t (x INTEGER)");
  h.sql.exec("INSERT INTO t VALUES (1)");
  await Promise.all(state.waits);
  assert.equal(state.storage.kv.get("herdlake:retry"), 1);
  assert.equal(state.storage.setAlarmCalls.length, 1);
});

test("a durable object migrate after uninstall reconnects and records failures again", async () => {
  const server = new FakeServer();
  const state = fakeState();
  const { db: _db, ...rest } = endpoint(server, "unused");
  const h = durableObject(state as any, rest);
  assert.equal(await h.sync(), "idle");
  await h.uninstall();
  // Server down during the migration: its wake fails and must schedule a retry.
  server.push(
    { throw: new Error("down") },
    { throw: new Error("down") },
    { throw: new Error("down") },
    { throw: new Error("down") },
  );
  await h.migrate(() => {
    state.storage.sql.exec("CREATE TABLE t (x INTEGER)");
  });
  assert.equal(state.storage.kv.get("herdlake:retry"), 1);
  assert.equal(state.storage.setAlarmCalls.length, 1);
  await Promise.all(state.waits);
});
