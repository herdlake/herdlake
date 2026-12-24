import { PROTOCOL_VERSION, buildRequest, parseReply } from "./wire.ts";
import type { Control, IngestRequest, JobResult, SourceKind, WireRows } from "./wire.ts";

export interface Endpoint {
  url: string;
  token: string;
  source: string;
  db: string;
  tenant?: string;
  fetch?: typeof fetch;
}

export interface Executor {
  kind: "d1" | "do" | "libsql";
  /** Runs the statements in one transaction and returns one result per statement. Throwing means the whole job was rolled back. */
  run(statements: string[]): Promise<WireRows[]>;
}

/**
 * "later": the server asked to come back at a time (see Session.retryAt), as a hosted server
 * does for a workspace that syncs on a schedule.
 */
export type SyncOutcome = "idle" | "limit" | "failed" | "later";

export interface SessionOptions {
  /** Longest a session may last, in milliseconds. */
  limitMs: number;
  /** How long the server holds a request waiting for a job. Default 2000. */
  holdMs?: number;
}

/** Longest error message sent back to the server, in characters. */
const ERROR_MAX = 1000;
/** Slack added to holdMs for the HTTP timeout of one request. */
const REQUEST_SLACK_MS = 10_000;
const CONTROL_DEFAULT_TIMEOUT_MS = 10_000;
/**
 * The server answers an uninstall once the database's current work ends, which may wait for a
 * job result up to its job_timeout_s (default 30 s) plus 10 s.
 */
const UNINSTALL_TIMEOUT_MS = 45_000;
/** Hosts plain http is allowed for: the push token travels with every request. */
const LOOPBACK = new Set(["127.0.0.1", "::1", "localhost"]);

/** Throws unless url is https, or http to a loopback address. Called when a handle is created. */
export function checkEndpointUrl(url: string): void {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error("herdlake: the endpoint url is not a valid URL");
  }
  if (parsed.protocol === "https:") return;
  const host = parsed.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (parsed.protocol === "http:" && LOOPBACK.has(host)) return;
  throw new Error(
    "herdlake: the endpoint url must use https (plain http only for 127.0.0.1, ::1 or localhost): the push token is sent with every request",
  );
}

const TRIGGER_QUERY =
  "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND substr(name, 1, 10) = '_herdlake_'";

/**
 * The statements that remove the Herdlake triggers, the only SQL the SDK writes itself.
 * Without names it is the query that lists them; with the names it is one DROP TRIGGER each.
 */
export function uninstallStatements(names?: string[]): string[] {
  if (names === undefined) return [TRIGGER_QUERY];
  return names.map((n) => `DROP TRIGGER IF EXISTS "${n.replaceAll('"', '""')}"`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** The server did not confirm an uninstall: nothing was removed and the database is still synced. */
export class UninstallNotConfirmed extends Error {
  constructor() {
    super("herdlake: the server did not confirm the uninstall; nothing was removed");
  }
}

/** The SDK side of one database: pushes write notifications and executes the jobs the server answers with. */

export class Session {
  #endpoint: Endpoint;
  #executor: Executor;
  #limitMs: number;
  #holdMs: number;
  #current: Promise<SyncOutcome> | undefined;
  /** A notify() since the last request was built. */
  #dirty = false;
  /** The time the last session was asked to come back at, when it ended as "later". */
  #retryAt: number | undefined;
  #lock: Promise<void> = Promise.resolve();
  #als: { getStore(): unknown; run<R>(store: unknown, fn: () => R): R } | undefined = (() => {
    try {
      const mod = (globalThis as any).process?.getBuiltinModule?.("node:async_hooks");
      return mod ? new mod.AsyncLocalStorage() : undefined;
    } catch {
      return undefined;
    }
  })();

  /** Throws when the endpoint url is not https (see checkEndpointUrl); never after construction. */
  constructor(endpoint: Endpoint, executor: Executor, options: SessionOptions) {
    checkEndpointUrl(endpoint.url);
    this.#endpoint = endpoint;
    this.#executor = executor;
    this.#limitMs = options.limitMs;
    this.#holdMs = options.holdMs ?? 2000;
  }

  /** Marks a write and makes sure a session runs. Never rejects. */
  notify(): Promise<SyncOutcome> {
    this.#dirty = true;
    if (!this.#current) {
      this.#current = this.#run().catch((): SyncOutcome => "failed");
    }
    return this.#current;
  }

  sync(): Promise<SyncOutcome> {
    return this.notify();
  }

  active(): Promise<SyncOutcome> | undefined {
    return this.#current;
  }

  /** When the last session ended as "later": the time (Unix ms) the server asked to come back. */
  retryAt(): number | undefined {
    return this.#retryAt;
  }

  /** Sends a control operation. True only on status 200; never throws. */
  async control(op: Control, timeoutMs: number = CONTROL_DEFAULT_TIMEOUT_MS): Promise<boolean> {
    try {
      const body = buildRequest(this.#base({ op }));
      const f = this.#endpoint.fetch ?? fetch;
      const resp = await f(this.#url(), {
        method: "POST",
        headers: this.#headers(),
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs),
      });
      await resp.body?.cancel().catch(() => {});
      return resp.status === 200;
    } catch {
      return false;
    }
  }

  /**
   * Runs fn while no job runs; jobs that arrive wait for it. fn must not call exclusive, migrate or
   * uninstall (this throws where the runtime has AsyncLocalStorage) and must not await notify() or
   * sync(): a job of that session waits for fn, which ends the session as "limit".
   */
  async exclusive<T>(fn: () => Promise<T> | T): Promise<T> {
    this.assertOutside();
    const release = (await this.#acquire())!;
    const section = { open: true };
    try {
      return await (this.#als ? this.#als.run(section, fn) : fn());
    } finally {
      section.open = false;
      release();
    }
  }

  /** Throws when called from inside an exclusive section (before anything is sent or taken): exclusive, migrate and uninstall cannot nest. */
  assertOutside(): void {
    const store = this.#als?.getStore() as { open: boolean } | undefined;
    if (store?.open) {
      throw new Error(
        "herdlake: exclusive, migrate and uninstall cannot be called from inside an exclusive section",
      );
    }
  }

  /** Takes the lock. With a deadline, gives up when it passes and returns undefined without holding the lock. */
  async #acquire(deadline?: number): Promise<(() => void) | undefined> {
    const prev = this.#lock;
    let release!: () => void;
    this.#lock = new Promise<void>((r) => (release = r));
    if (deadline === undefined) {
      await prev;
      return release;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = new Promise<false>((r) => {
      timer = setTimeout(() => r(false), Math.max(0, deadline - Date.now()));
    });
    const got = await Promise.race([prev.then(() => true as const), timedOut]);
    if (timer !== undefined) clearTimeout(timer);
    if (!got) {
      void prev.then(release);
      return undefined;
    }
    return release;
  }

  /** Wraps a schema migration: jobs pause, the triggers go, fn runs, jobs resume and the server is woken. */
  async migrate(fn: () => Promise<void> | void): Promise<void> {
    this.assertOutside();
    await this.control("pause", 5000);
    try {
      await this.exclusive(async () => {
        await this.#removeTriggers();
        await fn();
      });
    } finally {
      await this.control("resume", 5000);
      await this.notify();
    }
  }

  /** Asks the server to stop the database, then removes the triggers. Nothing is removed unless the server confirms. */
  async uninstall(): Promise<void> {
    this.assertOutside();
    if (!(await this.control("uninstall", UNINSTALL_TIMEOUT_MS))) {
      throw new UninstallNotConfirmed();
    }
    await this.exclusive(() => this.#removeTriggers());
  }

  async #removeTriggers(): Promise<void> {
    const [listed] = await this.#executor.run(uninstallStatements());
    const names = (listed?.rows ?? []).map((r) => String(r[0]));
    if (names.length > 0) await this.#executor.run(uninstallStatements(names));
  }

  #url(): string {
    return `${this.#endpoint.url.replace(/\/+$/, "")}/v1/ingest`;
  }

  #headers(): Record<string, string> {
    return {
      authorization: `Bearer ${this.#endpoint.token}`,
      "content-type": "application/json",
    };
  }

  #base(extra: Partial<IngestRequest>): IngestRequest {
    const r: IngestRequest = {
      v: PROTOCOL_VERSION,
      source: this.#endpoint.source,
      db: this.#endpoint.db,
      kind: this.#executor.kind as SourceKind,
    };
    if (this.#endpoint.tenant !== undefined) r.tenant = this.#endpoint.tenant;
    return { ...r, ...extra };
  }

  #fail(): SyncOutcome {
    return "failed";
  }

  #scrub(text: string): string {
    const t = this.#endpoint.token;
    return t ? text.split(t).join("***") : text;
  }

  /** One session. Its end clears #current in the same synchronous step that decides it. */
  async #run(): Promise<SyncOutcome> {
    await Promise.resolve();
    const deadline = Date.now() + this.#limitMs;
    this.#retryAt = undefined;
    let outcome: SyncOutcome = "failed";
    try {
      do {
        outcome = await this.#loop(deadline);
        // A notify that landed after the last idle reply, before this check, needs another pass.
      } while (outcome === "idle" && this.#dirty && Date.now() < deadline);
      if (outcome === "idle" && this.#dirty) outcome = "limit";
    } catch {
      outcome = this.#fail();
    }
    this.#current = undefined;
    return outcome;
  }

  async #loop(deadline: number): Promise<SyncOutcome> {
    const f = this.#endpoint.fetch ?? fetch;
    let wake = true;
    let result: JobResult | undefined;
    for (;;) {
      if (Date.now() >= deadline) return "limit";
      if (this.#dirty) wake = true;
      this.#dirty = false;
      const req = this.#base({});
      if (wake) req.wake = true;
      if (result) req.result = result;

      let status: number;
      let json: unknown = null;
      try {
        const left = Math.max(1, deadline - Date.now());
        const resp = await f(this.#url(), {
          method: "POST",
          headers: this.#headers(),
          body: JSON.stringify(buildRequest(req)),
          signal: AbortSignal.any([
            AbortSignal.timeout(this.#holdMs + REQUEST_SLACK_MS),
            AbortSignal.timeout(left),
          ]),
        });
        status = resp.status;
        try {
          json = await resp.json();
        } catch {
          json = null;
        }
      } catch {
        return Date.now() >= deadline ? "limit" : this.#fail();
      }

      if (status === 429) {
        const body = json as { retry_after_ms?: unknown } | null;
        const asked = typeof body?.retry_after_ms === "number" ? body.retry_after_ms : 1000;
        const left = Math.max(0, deadline - Date.now());
        await sleep(Math.min(asked, left));
        continue;
      }
      if (status === 503) {
        const at = (json as { retry_at_ms?: unknown } | null)?.retry_at_ms;
        if (typeof at === "number" && Number.isFinite(at)) {
          this.#retryAt = at;
          return "later";
        }
      }
      if (status !== 200) {
        if (status >= 400 && status < 500) {
          const e = (json as { error?: unknown } | null)?.error;
          const detail = typeof e === "string" ? `: ${this.#scrub(e).slice(0, 200)}` : "";
          console.warn(`herdlake: the server rejected the request with status ${status}${detail}`);
        }
        return this.#fail();
      }

      wake = false;
      result = undefined;
      let reply;
      try {
        reply = parseReply(json);
      } catch {
        return this.#fail();
      }
      if ("job" in reply) {
        const { id, statements } = reply.job;
        const outcome = await this.#execute(id, statements, deadline);
        if (outcome === undefined || Date.now() >= deadline) return "limit";
        result = outcome;
      } else if ("idle" in reply) {
        if (this.#dirty) continue;
        return "idle";
      } else {
        // An ok reply to a request without op is not part of the protocol.
        return this.#fail();
      }
    }
  }

  /** Runs a job under the lock. Undefined when the lock was not free before the deadline: the job is not run. */
  async #execute(id: string, statements: string[], deadline: number): Promise<JobResult | undefined> {
    const release = await this.#acquire(deadline);
    if (!release) return undefined;
    try {
      const results = await this.#executor.run(statements);
      return { job: id, results };
    } catch (e) {
      const message = e instanceof Error ? e.message : String(e);
      return { job: id, error: cut(this.#scrub(message).toWellFormed(), ERROR_MAX) };
    } finally {
      release();
    }
  }
}

/** The first n code points of text, so a surrogate pair is never split. */
function cut(text: string, n: number): string {
  let out = "";
  let count = 0;
  for (const ch of text) {
    if (count++ === n) break;
    out += ch;
  }
  return out;
}
