import { Session, UninstallNotConfirmed } from "./session.ts";
import type { Endpoint, Executor, SyncOutcome } from "./session.ts";
import { toWireValue } from "./wire.ts";
import type { WireRows } from "./wire.ts";
import { mayWrite } from "./d1.ts";

// Structural types of the parts of DurableObjectState the SDK uses. The real
// DurableObjectState fits them.

export interface SqlCursorLike {
  columnNames: string[];
  raw(): Iterable<unknown[]>;
}

export interface SqlStorageLike {
  exec(query: string, ...bindings: any[]): any;
}

export interface DurableObjectStorageLike<Sql extends SqlStorageLike = SqlStorageLike> {
  sql: Sql;
  transactionSync<T>(fn: () => T): T;
  get(key: string): Promise<any>;
  put(key: string, value: any): Promise<void>;
  delete(key: string): Promise<boolean>;
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
}

export interface DurableObjectStateLike<Sql extends SqlStorageLike = SqlStorageLike> {
  id: { toString(): string };
  storage: DurableObjectStorageLike<Sql>;
  waitUntil?(p: Promise<any>): void;
}

export interface DurableObjectHandle<Sql extends SqlStorageLike = SqlStorageLike> {
  /** `ctx.storage.sql`, wrapped: writes through it wake the server. */
  sql: Sql;
  notify(): void;
  sync(): Promise<SyncOutcome>;
  /** Call from the class's alarm(): resumes a session that failed or ran out of time. */
  alarm(): Promise<void>;
  migrate(fn: () => Promise<void> | void): Promise<void>;
  uninstall(): Promise<void>;
}

/** Storage key holding the number of failed or unfinished sessions in a row. */
const RETRY_KEY = "herdlake:retry";
/**
 * Storage key set by uninstall(): a new instance of the object (after an eviction or a restart)
 * does not wake the server at construction, which would connect it again. A write, migrate() or
 * sync() removes it.
 */
const UNINSTALLED_KEY = "herdlake:uninstalled";
const FIRST_RETRY_MS = 5_000;
const MAX_RETRY_MS = 300_000;

function doExecutor(ctx: DurableObjectStateLike): Executor {
  return {
    kind: "do",
    async run(statements: string[]): Promise<WireRows[]> {
      return ctx.storage.transactionSync(() =>
        statements.map((s) => {
          const c = ctx.storage.sql.exec(s) as SqlCursorLike;
          return {
            columns: [...c.columnNames],
            rows: [...c.raw()].map((r) => r.map(toWireValue)),
          };
        }),
      );
    },
  };
}

/** `ctx.storage.sql` with exec() notifying after statements that may write. */
function wrapSql<Sql extends SqlStorageLike>(sql: Sql, notify: () => void): Sql {
  return new Proxy(sql, {
    get(target, prop) {
      const v = Reflect.get(target, prop, target);
      if (typeof v !== "function") return v;
      if (prop === "exec") {
        return (query: unknown, ...bindings: unknown[]) => {
          try {
            return v.call(target, query, ...bindings);
          } finally {
            // A multi-statement exec may have run in part before it threw.
            if (mayWrite(query)) notify();
          }
        };
      }
      // Classes (Cursor, Statement) are returned as they are; methods keep their receiver.
      if (typeof prop === "string" && /^[A-Z]/.test(prop)) return v;
      return v.bind(target);
    },
  });
}

/**
 * Connects a SQLite-backed Durable Object to Herdlake. Call it in the
 * constructor; it wakes the server once, unless the object was uninstalled
 * (until its next write). Write through `handle.sql`. A
 * session that fails or reaches `sessionLimitMs` (default 5 minutes)
 * schedules an alarm when the object has none (5 s, doubling up to 5
 * minutes); the class's alarm() must call `handle.alarm()`.
 */
export function durableObject<Sql extends SqlStorageLike>(
  ctx: DurableObjectStateLike<Sql>,
  opts: Omit<Endpoint, "db"> & { db?: string; sessionLimitMs?: number },
): DurableObjectHandle<Sql> {
  const { sessionLimitMs, db, ...rest } = opts;
  const session = new Session(
    { ...rest, db: db ?? ctx.id.toString() },
    doExecutor(ctx as DurableObjectStateLike),
    { limitMs: sessionLimitMs ?? 300_000 },
  );
  const storage = ctx.storage;
  /**
   * Set by uninstall(), cleared by the next write (which reconnects). While
   * set, a session that was in flight at the uninstall records no retry:
   * its key or alarm would reconnect the object without any write.
   */
  let uninstalled = false;
  /** Storage may hold UNINSTALLED_KEY: unknown until read at construction, true after uninstall(). */
  let marked = true;
  /** Writes (and migrate or sync calls) so far: the construction's read ignores what they cleared. */
  let connects = 0;

  /** A write reconnects an uninstalled object: the persisted marker goes. Never throws. */
  const reconnect = (): void => {
    connects++;
    uninstalled = false;
    if (!marked) return;
    marked = false;
    try {
      void storage.delete(UNINSTALLED_KEY).catch(() => {});
    } catch {
      // The marker only skips one wake at the next construction.
    }
  };

  /** Records the outcome: count and schedule a retry, or clear the count. Never throws. */
  const settle = async (outcome: SyncOutcome): Promise<void> => {
    try {
      if (outcome === "idle") {
        if ((await storage.get(RETRY_KEY)) !== undefined) await storage.delete(RETRY_KEY);
        return;
      }
      if (outcome === "later") {
        // Not a failure: the server answered and named the time to come back.
        const at = session.retryAt();
        if ((await storage.get(RETRY_KEY)) !== undefined) await storage.delete(RETRY_KEY);
        if (uninstalled || at === undefined) return;
        const alarmAt = await storage.getAlarm();
        // A pending alarm may be the class's own: it is left alone. When it fires, the
        // object asks again and is told the same time.
        if ((alarmAt === null || alarmAt <= Date.now()) && !uninstalled) {
          try {
            await storage.setAlarm(at);
          } catch {
            // The class has no alarm handler: the next write retries.
          }
        }
        return;
      }
      const before = await storage.get(RETRY_KEY);
      // Checked right before each write: storage operations apply in call
      // order, so uninstall()'s delete always comes after a put issued here.
      if (uninstalled) return;
      const attempts = (typeof before === "number" ? before : 0) + 1;
      await storage.put(RETRY_KEY, attempts);
      if (uninstalled) return;
      // Inside a running alarm handler getAlarm() may still return the alarm that is running.
      const alarmAt = await storage.getAlarm();
      if ((alarmAt === null || alarmAt <= Date.now()) && !uninstalled) {
        const delay = Math.min(MAX_RETRY_MS, FIRST_RETRY_MS * 2 ** Math.min(attempts - 1, 30));
        try {
          await storage.setAlarm(Date.now() + delay);
        } catch {
          // The class has no alarm handler: the next write retries.
        }
      }
    } catch {
      // Storage errors must not escape; the next write retries.
    }
  };

  /** One bookkeeping promise per session, registered with waitUntil at every notify. */
  const tracked = new WeakMap<Promise<SyncOutcome>, Promise<SyncOutcome>>();
  const track = (p: Promise<SyncOutcome>): Promise<SyncOutcome> => {
    let t = tracked.get(p);
    if (!t) {
      t = p.then(async (outcome) => {
        await settle(outcome);
        return outcome;
      });
      tracked.set(p, t);
    }
    try {
      ctx.waitUntil?.(t);
    } catch {
      // Ignored: the object stays alive while the session runs.
    }
    return t;
  };

  const notify = (): void => {
    try {
      reconnect();
      void track(session.notify());
    } catch {
      // Never throw into a write.
    }
  };
  const sync = (): Promise<SyncOutcome> => {
    reconnect();
    return track(session.sync());
  };

  /** The construction's wake, skipped while the object is uninstalled. Never rejects. */
  const before = connects;
  const started: Promise<void> = (async () => {
    let stored: unknown;
    try {
      stored = await storage.get(UNINSTALLED_KEY);
    } catch {
      stored = undefined;
    }
    if (connects !== before) return;
    if (stored !== undefined) {
      uninstalled = true;
      return;
    }
    marked = false;
    try {
      void track(session.notify());
    } catch {
      // Never throw from the constructor's wake.
    }
  })();
  try {
    ctx.waitUntil?.(started);
  } catch {
    // Ignored: the read is short.
  }

  const handle: DurableObjectHandle<Sql> = {
    sql: wrapSql(storage.sql, notify),
    notify,
    sync,
    async alarm(): Promise<void> {
      await started;
      if (uninstalled) return;
      let pending: unknown;
      try {
        pending = await storage.get(RETRY_KEY);
      } catch {
        return;
      }
      if (pending === undefined || uninstalled) return;
      await track(session.sync());
    },
    async migrate(fn) {
      // migrate() wakes the server afterwards, which reconnects an
      // uninstalled object like a write does, so its failures retry again.
      reconnect();
      try {
        await session.migrate(fn);
      } finally {
        // migrate's own wake is not tracked: this one records its outcome (and the alarm).
        await track(session.sync());
      }
    },
    async uninstall() {
      // Kept across evictions: a new instance must not reconnect at construction. Written before
      // the server is asked, so an eviction while the server works on it does not reconnect either.
      const mark = async (): Promise<void> => {
        try {
          await storage.put(UNINSTALLED_KEY, Date.now());
          marked = true;
        } catch {
          // Without it the next construction connects the object again.
        }
      };
      // A nested call fails before anything is written.
      session.assertOutside();
      await mark();
      try {
        await session.uninstall();
      } catch (e) {
        if (e instanceof UninstallNotConfirmed && marked) {
          // The server still syncs the database: the next construction must wake it.
          marked = false;
          try {
            await storage.delete(UNINSTALLED_KEY);
          } catch {
            // Only skips one wake at the next construction; the next write reconnects.
          }
        }
        throw e;
      }
      uninstalled = true;
      // A write while the server worked on it took the marker away.
      if (!marked) await mark();
      try {
        // A pending retry must not reconnect the object from its alarm.
        if ((await storage.get(RETRY_KEY)) !== undefined) await storage.delete(RETRY_KEY);
      } catch {
        // The key only makes the next alarm sync once more.
      }
    },
  };
  return handle;
}
