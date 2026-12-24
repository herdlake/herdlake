import { Session } from "./session.ts";
import type { Endpoint, Executor, SyncOutcome } from "./session.ts";
import { toWireValue } from "./wire.ts";
import type { WireRows } from "./wire.ts";

// Structural types of the parts of a @libsql/client Client the SDK uses, so
// the package does not need the client's types. The real Client fits them.

export interface LibsqlResultSetLike {
  columns: ArrayLike<string>;
  rows: ArrayLike<ArrayLike<unknown>>;
}

export interface LibsqlClientLike {
  execute(...args: any[]): Promise<any>;
  batch(statements: any[], mode?: any): Promise<any[]>;
  executeMultiple(sql: string): Promise<void>;
  transaction(...args: any[]): Promise<any>;
}

export interface LibsqlHandle<C extends LibsqlClientLike = LibsqlClientLike> {
  /** The client, wrapped: writes through it wake the server. */
  client: C;
  notify(): void;
  sync(): Promise<SyncOutcome>;
  migrate(fn: () => Promise<void> | void): Promise<void>;
  uninstall(): Promise<void>;
}

function libsqlExecutor(client: LibsqlClientLike): Executor {
  return {
    kind: "libsql",
    async run(statements: string[]): Promise<WireRows[]> {
      if (statements.length === 0) return [];
      const results = (await client.batch(statements, "write")) as LibsqlResultSetLike[];
      return results.map((r) => {
        const columns = Array.from(r.columns, String);
        return {
          columns,
          rows: Array.from(r.rows, (row) => columns.map((_, i) => toWireValue(row[i]))),
        };
      });
    },
  };
}

function affected(rs: unknown): boolean {
  try {
    return Number((rs as { rowsAffected?: unknown } | null)?.rowsAffected) > 0;
  } catch {
    return false;
  }
}

function bindAll<T extends object>(target: T, overrides: (prop: PropertyKey, v: Function) => unknown): T {
  return new Proxy(target, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if (typeof v !== "function") return v;
      const o = overrides(prop, v);
      return o === undefined ? v.bind(t) : o;
    },
  });
}

function wrapTransaction<T extends object>(tx: T, notify: () => void): T {
  return bindAll(tx, (prop, v) =>
    prop === "commit"
      ? (...a: unknown[]) =>
          Promise.resolve(v.apply(tx, a)).then((r) => {
            notify();
            return r;
          })
      : undefined,
  );
}

function wrapClient<C extends LibsqlClientLike>(client: C, notify: () => void): C {
  return bindAll(client, (prop, v) => {
    switch (prop) {
      case "execute":
        return (...a: unknown[]) =>
          Promise.resolve(v.apply(client, a)).then((rs) => {
            if (affected(rs)) notify();
            return rs;
          });
      case "batch":
      case "migrate":
        return (...a: unknown[]) =>
          Promise.resolve(v.apply(client, a)).then((rs) => {
            if (prop === "migrate" || a[1] !== "read") notify();
            return rs;
          });
      case "executeMultiple":
        return (...a: unknown[]) => Promise.resolve(v.apply(client, a)).finally(notify);
      case "transaction":
        return (...a: unknown[]) =>
          Promise.resolve(v.apply(client, a)).then((tx) =>
            typeof tx === "object" && tx !== null ? wrapTransaction(tx, notify) : tx,
          );
      default:
        return undefined;
    }
  });
}

/**
 * Connects a @libsql/client Client (Turso, libSQL server or a local file) to
 * Herdlake. Write through `handle.client`. Sessions last at most
 * `sessionLimitMs` (default 60 s); pass `waitUntil` where the runtime has
 * one, else call `sync()` to finish the work.
 */
export function libsql<C extends LibsqlClientLike>(
  client: C,
  opts: Endpoint & { waitUntil?: (p: Promise<unknown>) => void; sessionLimitMs?: number },
): LibsqlHandle<C> {
  const { sessionLimitMs, waitUntil, ...endpoint } = opts;
  const session = new Session(endpoint, libsqlExecutor(client), { limitMs: sessionLimitMs ?? 60_000 });
  const register = (p: Promise<SyncOutcome>): Promise<SyncOutcome> => {
    try {
      waitUntil?.(p);
    } catch {
      // A refused promise must not break the caller's write.
    }
    return p;
  };
  const notify = (): void => {
    try {
      register(session.notify());
    } catch {
      // Never throw into a write.
    }
  };
  return {
    client: wrapClient(client, notify),
    notify,
    sync: () => register(session.sync()),
    migrate: (fn) => session.migrate(fn),
    uninstall: () => session.uninstall(),
  };
}
