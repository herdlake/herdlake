# @herdlake/sdk

This is the SDK's reference. The project README (`../../README.md`) covers the server: setup, source configuration, querying, limitations and the full configuration reference.

Push changes of Cloudflare D1, SQLite-backed Durable Objects and libSQL (Turso, a libSQL server or a local file) to a Herdlake server, which writes them to the lake.

The package is not published yet (`"private": true`); build it with `npm run build` and depend on the folder. Apache-2.0.

## How it works

Herdlake captures changes with triggers inside your database: every write also records a row in `_herdlake_changes`, in the same transaction. The SDK wraps your binding or client. After a write it wakes the server, and the server answers with the SQL to run next (read changes, clean up, install triggers, page through a snapshot, compare the schema). The SDK runs that SQL on your database and sends the raw result back. All SQL comes from the server, so the SDK carries no SQL of its own except dropping the triggers on `uninstall()` and `migrate()`.

One request carries the result of the previous job, a wake flag (there were writes since the last job) and waits up to `server.hold_ms` for the next job. After a write that is two HTTP round trips: one that wakes the server and takes the read job, one that returns the result. The changes are deleted from `_herdlake_changes` on the next read, after the lake has committed them.

An `idle` reply means synced: the server sends it only once the changes the session read are committed to the lake. Until then it holds the request (at most 10 s from its start). When the server is stopping, when its work on the database failed, when the commit takes longer than that, when a wake got no job within those 10 s, or when a job result arrives that the server no longer waits for (the job timed out, or the server restarted), it answers 503: the session ends as failed and the SDK retries with a wake (a Durable Object from its alarm, with backoff; D1 and libSQL on the next write or `sync()`). After failures the server backs off before it works on the database again, but a wake waits at most 4 s, so the retry is served within its request; a database that keeps failing is retried at most once per 4 s however often it is written.

Connecting is consent: the first time the SDK talks to the server for a database, the server installs the triggers on every table of that database and takes a snapshot of it.

## Server configuration

Each SDK `source` is a `[[source]]` with `mode = "push"` on the server, and the server needs `server.push_token` (at least 16 bytes, shared by all push sources). See "Sources" and "Configuration reference" in the project README for every field, the optional fallback poll with platform credentials, and the limits of `server.hold_ms` (at most 5000) and `server.job_timeout_s` (at most 35).

```toml
[server]
listen = "0.0.0.0:8080"
push_token = "${HERDLAKE_PUSH_TOKEN}"

[[source]]
name = "app"            # the SDK's `source`
kind = "d1"             # or "do" (push only), "libsql"
mode = "push"
```

`herdlake install` and `herdlake uninstall` refuse push sources (exit code 2): the SDK connects and disconnects them. `herdlake sync` works: the snapshot starts the next time the SDK connects.

A request that carries a wake, or one that waits for the commit, is held at most 10 s from its start. The SDK's request timeout is 12 s: its fixed 2 s hold plus 10 s; an uninstall waits up to 45 s.

## The push token

One token (`server.push_token`) serves every push source of the server. Whoever holds it can push results for any database of any push source, and so forge the data the lake gets for it; the server's jobs also run arbitrary SQL through the SDK's database. A leaked Worker secret exposes all sources, not only that Worker's. Keep it only in a Worker secret (`wrangler secret put HERDLAKE_TOKEN`) or an environment variable. Never commit it, put it in `vars`, or send it to a browser.

The SDK sends the token with every request, so the server's URL must use `https`. Creating a handle with a plain `http` URL throws (at creation, never on a write), except for `127.0.0.1`, `::1` and `localhost`, for local tests. Put the server behind a TLS proxy or tunnel.

## D1 in a Worker

```ts
import { d1 } from "@herdlake/sdk";

interface Env {
  DB: D1Database;
  HERDLAKE_URL: string;
  HERDLAKE_TOKEN: string; // a secret
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const hl = d1(env.DB, ctx, {
      url: env.HERDLAKE_URL,
      token: env.HERDLAKE_TOKEN,
      source: "app",
      db: "main",          // the D1 database name if the source has credentials
      tenant: "acme",      // optional
    });
    // Write through hl.db: prepare/bind/run/all/first/raw, batch, exec and
    // withSession() all work as on the binding.
    await hl.db.prepare("INSERT INTO orders (item) VALUES (?)").bind("book").run();
    return new Response("ok");
  },
};
```

The session runs in `ctx.waitUntil`, so the response is not delayed. Handles of the same database in one isolate share one session; the first handle's options (and binding) are the ones it keeps.

**`meta.changes` counts the trigger's rows.** Once the triggers are installed, D1's `meta.changes` (and `rows_written`) include the rows the triggers write into `_herdlake_changes`. Code that checks `changes === 1` after an insert or update breaks; check `changes > 0`, or read the row back.

## Durable Objects

```ts
import { DurableObject } from "cloudflare:workers";
import { durableObject, wakeAll } from "@herdlake/sdk";
import type { DurableObjectHandle } from "@herdlake/sdk";

export class Room extends DurableObject<Env> {
  hl: DurableObjectHandle;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    // db defaults to ctx.id.toString().
    this.hl = durableObject(ctx, { url: env.HERDLAKE_URL, token: env.HERDLAKE_TOKEN, source: "rooms" });
  }

  post(text: string) {
    // Write through hl.sql instead of ctx.storage.sql.
    this.hl.sql.exec("INSERT INTO messages (text) VALUES (?)", text);
  }

  async alarm() {
    // Required: resumes a session that failed or ran out of time. Returns
    // at once when the SDK has nothing pending.
    await this.hl.alarm();
    // ... your own alarm work
  }

  // Required for wakeAll().
  herdlakeWake() {
    return this.hl.sync();
  }
}

// In a Worker (for example a one-off admin route or a cron): connect objects
// that existed before the SDK was added.
export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const result = await wakeAll(env.ROOM, ["room-1", "room-2"]); // names, or DurableObjectIds
    // result = { woken, failed: [{ id, error }] }; run it again for the failed ones.
    return Response.json(result);
  },
};
```

- **Alarms.** A session that fails or reaches its limit schedules a retry alarm (5 s, doubling up to 5 minutes), but only when the object has no alarm set: the SDK never moves or overwrites your alarm, it waits for it to fire. That is why your `alarm()` must call `hl.alarm()`. A hosted server that syncs a workspace on a schedule can instead answer 503 with `retry_at_ms` (a Unix time in milliseconds): the session ends as `later`, no failure is counted, and the object sets its alarm to that time when it has none pending (a pending alarm is left alone: when it fires, the object asks again and is told the same time). A class without an `alarm()` handler cannot get the retry alarm; it syncs again on its next write.
- **Objects that were never woken** run no code, so their data never reaches the lake. Define `herdlakeWake()` as above and call `wakeAll` with their ids or names once after adding the SDK. Failures are listed, not thrown; call it again with the failed ones.
- **`deleteAll()`** removes the trigger tables too. The next write reconnects the object and the server takes a full snapshot again (the lake's rows for it are replaced in one commit).

## Turso or libSQL in Node

```ts
import { createClient } from "@libsql/client";
import { libsql } from "@herdlake/sdk";

const client = createClient({ url: process.env.TURSO_URL!, authToken: process.env.TURSO_TOKEN });
const hl = libsql(client, {
  url: process.env.HERDLAKE_URL!,
  token: process.env.HERDLAKE_TOKEN!,
  source: "turso",
  db: "main",               // the name in the source's `databases` if it has a fallback
});

await hl.client.execute({ sql: "INSERT INTO orders (item) VALUES (?)", args: ["book"] });
// execute, batch, executeMultiple, transaction (on commit) and migrate wake the server.

// A short-lived process (script, serverless function) waits for the session:
await hl.sync();
```

Where the runtime has `waitUntil` (Vercel, Netlify, a Worker), pass it as `waitUntil: (p) => ctx.waitUntil(p)`.

## Sessions and their limits

One session runs jobs until the server answers idle, or until its limit:

| Runtime | Limit | When the work is not done |
|---|---|---|
| Worker (D1) | 25 s (`waitUntil` allows 30 s) | the next write, the server's fallback poll if the source has credentials, or `sync()` from a cron trigger |
| Durable Object | 5 minutes | the retry alarm |
| Node (libSQL) | 60 s | call `sync()` again |

The first snapshot of a large D1 database takes several sessions. Without credentials on the source, it goes on only when writes wake the server; for a database that is seldom written, call `sync()` from a cron trigger until it is done:

```ts
export default {
  async scheduled(_event: ScheduledController, env: Env, ctx: ExecutionContext) {
    const hl = d1(env.DB, ctx, { url: env.HERDLAKE_URL, token: env.HERDLAKE_TOKEN, source: "app", db: "main" });
    await hl.sync();
  },
};
```

## Schema migrations

Adding tables and adding columns need nothing: run them as usual. The server notices the change, reinstalls the triggers and fills in the rest.

Only dropping or renaming a column needs the wrapper: the triggers name every column, so a `DROP COLUMN` fails while they are installed, and a rename would leave them out of step with the table. Wrap such migrations:

```ts
await hl.migrate(async () => {
  await env.DB.exec("ALTER TABLE orders DROP COLUMN note"); // the raw binding, not hl.db
});
```

`migrate()` pauses the server's jobs for this database (up to `server.pause_ttl_s`, default 600 s), drops the triggers, runs your function, then resumes and wakes the server. It goes on with the migration even when the server cannot be reached.

- Writes made while the wrap is open are not lost: they are not captured, but the server takes a snapshot of every table afterwards, which brings them in.
- After a migration the server reinstalls the triggers and takes a new snapshot of all tables of the database (every table lost its triggers).
- Inside the function, do not call `migrate()` or `uninstall()`, and do not await `sync()`. With `nodejs_compat` (Workers) or in Node, a nested call throws; without `AsyncLocalStorage` it can deadlock until the session limit.

## Uninstall

```ts
await hl.uninstall();
```

The server marks the database not installed, then the SDK drops the Herdlake triggers (the `_herdlake_changes` and `_herdlake_meta` tables stay, like `herdlake uninstall`). Nothing is dropped unless the server confirms. The server answers once its current work on the database ends, which can take up to `server.job_timeout_s` + 10 s; the SDK waits 45 s. When the request gives up first, the server does not apply the uninstall either.

A Durable Object also stores a marker (`herdlake:uninstalled`), written before the server is asked and removed again if the server does not confirm (an uninstall cut short by an eviction while the request runs can leave it behind: retries then stop until the next write), so a new instance of the object (after an eviction or a restart) does not connect it again from its constructor, and pending retries stop. Any later write through the SDK (or `migrate()`, or `sync()`) connects the database again and removes the marker: the triggers come back and the server takes a snapshot of the tables. To stop for good, remove the SDK wrapper from your code as well.

## Notes

- **Workers need `nodejs_compat`.** The SDK detects nested `migrate()` / `uninstall()` calls with `AsyncLocalStorage`, which Workers expose only with that flag.
- **Which calls wake the server.** D1: `run()`, `all()` and `batch()` when D1 reports `changed_db`; `first()` and `raw()` when the statement does not start with `SELECT`, `WITH`, `PRAGMA` or `EXPLAIN` (after comments), so a `WITH ... INSERT` through `first()` or `raw()` does not wake it; `exec()` always. Durable Objects: `sql.exec()` by the same first-keyword rule, so a multi-statement string that starts with `SELECT` and writes later does not wake it. A missed wake is caught by the next write; call `notify()` after such writes to be sure.
- **Errors never reach your writes.** Wake and session failures are swallowed (and logged as warnings when the server rejects a request).
- Values in results are sent as `null`, numbers or strings; the server's queries only produce those.
