import { Session } from "./session.ts";
import type { Endpoint, Executor, SyncOutcome } from "./session.ts";
import { toWireValue } from "./wire.ts";
import type { WireRows } from "./wire.ts";

// Structural types of the parts of a D1 binding the SDK uses, so the package
// does not depend on @cloudflare/workers-types. The real D1Database fits them.

export interface D1ResultLike {
  results?: unknown[];
  meta?: { changed_db?: boolean };
}

export interface D1PreparedStatementLike {
  bind(...values: any[]): D1PreparedStatementLike;
  run(): Promise<any>;
  all(): Promise<any>;
  first(...args: any[]): Promise<any>;
  raw(...args: any[]): Promise<any>;
}

export interface D1DatabaseLike {
  prepare(query: string): any;
  batch(statements: any[]): Promise<any[]>;
  exec(query: string): Promise<any>;
}

export interface D1Handle<DB extends D1DatabaseLike = D1DatabaseLike> {
  /** The binding, wrapped: writes through it wake the server. */
  db: DB;
  notify(): void;
  sync(): Promise<SyncOutcome>;
  migrate(fn: () => Promise<void> | void): Promise<void>;
  uninstall(): Promise<void>;
}

export interface WaitUntil {
  waitUntil(p: Promise<unknown>): void;
}

/** Sessions of this isolate, by `url|source|db`. */
const sessions = new Map<string, Session>();

const READ_HEAD = /^(select|with|pragma|explain)(?![a-z0-9_$])/i;

/**
 * Whether a statement may write: true unless, after leading whitespace and
 * comments, it starts with SELECT, WITH, PRAGMA or EXPLAIN.
 */
export function mayWrite(sql: unknown): boolean {
  if (typeof sql !== "string") return true;
  let i = 0;
  for (;;) {
    while (i < sql.length && /\s/.test(sql[i]!)) i++;
    if (sql.startsWith("--", i)) {
      const end = sql.indexOf("\n", i);
      if (end < 0) return false;
      i = end + 1;
    } else if (sql.startsWith("/*", i)) {
      const end = sql.indexOf("*/", i + 2);
      if (end < 0) return false;
      i = end + 2;
    } else {
      break;
    }
  }
  return !READ_HEAD.test(sql.slice(i, i + 16));
}

function changedDb(r: unknown): boolean {
  try {
    return (r as D1ResultLike | null)?.meta?.changed_db === true;
  } catch {
    return false;
  }
}

/** The binding objects behind our wrappers, so the real batch() gets real statements. */
const originals = new WeakMap<object, object>();

function unwrap<T>(v: T): T {
  return (typeof v === "object" && v !== null ? (originals.get(v) as T | undefined) : undefined) ?? v;
}

function wrapStatement<S extends object>(st: S, sql: unknown, notify: () => void): S {
  const write = mayWrite(sql);
  const proxy = new Proxy(st, {
    get(target, prop) {
      const v = Reflect.get(target, prop, target);
      if (typeof v !== "function") return v;
      switch (prop) {
        case "bind":
          return (...a: unknown[]) => {
            const next = v.apply(target, a);
            return typeof next === "object" && next !== null ? wrapStatement(next, sql, notify) : next;
          };
        case "run":
        case "all":
          return (...a: unknown[]) =>
            Promise.resolve(v.apply(target, a)).then((r) => {
              if (changedDb(r)) notify();
              return r;
            });
        case "first":
        case "raw":
          return (...a: unknown[]) =>
            Promise.resolve(v.apply(target, a)).then((r) => {
              if (write) notify();
              return r;
            });
        default:
          return v.bind(target);
      }
    },
  });
  originals.set(proxy, st);
  return proxy;
}

/** Wraps a D1Database or a D1DatabaseSession. */
function wrapDb<T extends object>(db: T, notify: () => void): T {
  return new Proxy(db, {
    get(target, prop) {
      const v = Reflect.get(target, prop, target);
      if (typeof v !== "function") return v;
      switch (prop) {
        case "prepare":
          return (sql: unknown, ...a: unknown[]) => {
            const st = v.call(target, sql, ...a);
            return typeof st === "object" && st !== null ? wrapStatement(st, sql, notify) : st;
          };
        case "batch":
          return (statements: unknown, ...a: unknown[]) => {
            const real = Array.isArray(statements) ? statements.map(unwrap) : statements;
            return Promise.resolve(v.call(target, real, ...a)).then((rs) => {
              if (Array.isArray(rs) && rs.some(changedDb)) notify();
              return rs;
            });
          };
        case "exec":
          return (...a: unknown[]) => Promise.resolve(v.apply(target, a)).finally(notify);
        case "withSession":
          return (...a: unknown[]) => {
            const s = v.apply(target, a);
            return typeof s === "object" && s !== null ? wrapDb(s, notify) : s;
          };
        default:
          return v.bind(target);
      }
    },
  });
}

/** Runs a job as one D1 batch (one transaction) on the raw binding. */
function d1Executor(binding: D1DatabaseLike): Executor {
  return {
    kind: "d1",
    async run(statements: string[]): Promise<WireRows[]> {
      if (statements.length === 0) return [];
      const results = await binding.batch(statements.map((s) => binding.prepare(s)));
      return results.map((r: D1ResultLike) => {
        const rows = (r?.results ?? []) as Record<string, unknown>[];
        const columns = rows.length > 0 ? Object.keys(rows[0]!) : [];
        return { columns, rows: rows.map((row) => columns.map((c) => toWireValue(row[c]))) };
      });
    },
  };
}

/**
 * Connects a D1 binding to Herdlake for the current request. Write through
 * `handle.db`; each write wakes the server, and the session runs in
 * `ctx.waitUntil` (at most `sessionLimitMs`, default 25 s). Handles of the
 * same database share one session per isolate.
 */
export function d1<DB extends D1DatabaseLike>(
  binding: DB,
  ctx: WaitUntil,
  opts: Endpoint & { sessionLimitMs?: number },
): D1Handle<DB> {
  const { sessionLimitMs, ...endpoint } = opts;
  const key = `${endpoint.url}|${endpoint.source}|${endpoint.db}`;
  let session = sessions.get(key);
  if (!session) {
    session = new Session(endpoint, d1Executor(binding), { limitMs: sessionLimitMs ?? 25_000 });
    sessions.set(key, session);
  }
  const s = session;
  const register = (p: Promise<SyncOutcome>): Promise<SyncOutcome> => {
    try {
      ctx.waitUntil(p);
    } catch {
      // A context that refuses the promise must not break the caller's write.
    }
    return p;
  };
  const notify = (): void => {
    try {
      register(s.notify());
    } catch {
      // Never throw into a write.
    }
  };
  return {
    db: wrapDb(binding, notify),
    notify,
    sync: () => register(s.sync()),
    migrate: (fn) => s.migrate(fn),
    uninstall: () => s.uninstall(),
  };
}
