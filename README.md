# Herdlake

## What it is

Herdlake syncs thousands of small single-tenant SQLite-family databases (Cloudflare D1, SQLite-backed Durable Objects, Turso and libSQL) into one DuckLake lake on storage you own, within about a second, so one SQL statement can query every tenant at once. It serves those queries over HTTP and the Postgres wire protocol (psql, Metabase and Grafana connect as to a Postgres server), and it can publish the lake as Iceberg tables to any Iceberg REST catalog for other engines.

It is one program (`herdlake`) plus one PostgreSQL database for the lake catalog. Changes are captured by triggers inside your databases, in the same transaction as your writes. Databases either push their changes through the TypeScript SDK (D1, Durable Objects, libSQL) or are polled by the server (D1 through the Cloudflare API, libSQL over HTTP). Values are kept losslessly: a value that does not fit its lake column type is stored as NULL with the original kept in a `_hl_mismatch` column, never silently changed.

Herdlake is meant for a developer who deploys it for one application. The query token sees every tenant: it is not meant to be handed to end customers.

## Quick start

The quick start runs Herdlake, its PostgreSQL catalog and a demo writer that keeps changing 20 SQLite tenant databases, then queries all 20 tenants with one SQL statement. It needs Docker with Compose v2.17 or later (the compose file uses `dockerfile_inline`). The second query below needs a local `psql`; the first needs only `curl`.

Run these commands:

```sh
git clone https://github.com/herdlake/herdlake.git
cd herdlake
docker compose -f deploy/compose.yml --profile demo up -d
```

The first run pulls the image `ghcr.io/herdlake/herdlake:0.1` (linux/amd64 and linux/arm64); nothing is compiled. To build it yourself, see [Build from source](#build-from-source). Once the containers are up, ask for orders per tenant across all 20 tenant databases:

```sh
docker compose -f deploy/compose.yml exec herdlake herdlake query "SELECT _hl_tenant, count(*) AS orders, sum(amount_cents) AS cents FROM demo.orders GROUP BY _hl_tenant ORDER BY _hl_tenant"
```

If the query fails with `has no table` or returns fewer than 20 tenants, Herdlake is still taking the first snapshots of the new databases: run it again after a few seconds. The same query over HTTP and over the Postgres protocol (the demo password is the demo query token, `demo-query-token-change-me`):

```sh
curl -s http://127.0.0.1:8080/v1/query -H "Authorization: Bearer demo-query-token-change-me" -H "Content-Type: application/json" -d '{"sql": "SELECT count(DISTINCT _hl_tenant) AS tenants, count(*) AS orders FROM demo.orders"}'
PGPASSWORD=demo-query-token-change-me psql "host=127.0.0.1 port=5433 user=herdlake dbname=herdlake sslmode=disable" -c "SELECT count(DISTINCT _hl_tenant) AS tenants, count(*) AS orders FROM demo.orders"
```

The status page is at http://127.0.0.1:8080/status (any user name, password `demo-admin-token-change-me`). To stop and remove everything, including the demo data and the two images:

```sh
docker compose -f deploy/compose.yml --profile demo down -v
docker image rm ghcr.io/herdlake/herdlake:0.1 herdlake-demo-writer:local
```

Measured on the machine in [Benchmarks](#benchmarks) on 2026-12-21: with the image already present, the first cross-tenant query result over all 20 tenants came 130 s after `docker compose up` started (120 s of it was `up` itself, including pulling `postgres:18`).

Notes on the compose setup and the image:

- **Ports.** Both ports are published on the host's loopback only: 8080 (HTTP: queries, `/healthz`, `/status`, `/metrics`) and 5433 (Postgres protocol). When a port is taken, set `HERDLAKE_HTTP_PORT` or `HERDLAKE_PG_PORT` before `up`. Remote BI tools need a TLS proxy in front (see [Security](#security)).
- **Tokens and password.** The compose file has demo defaults marked `change-me`. Set `HERDLAKE_QUERY_TOKEN`, `HERDLAKE_ADMIN_TOKEN` and `HERDLAKE_PG_PASSWORD` in the environment or in a `.env` file next to `deploy/compose.yml` before exposing anything. That `.env` is excluded from the image build context. The password goes into a libpq connection string in single quotes, so it must not contain `'` or `\`.
- **Image.** The image is 473 MB as `docker images` shows it (115 MB compressed). 167 MB of that are the DuckDB extensions (ducklake, postgres, httpfs, parquet), which are installed at build time so the container never downloads anything at run time. It runs as a non-root user (uid 10001). Releases are tagged with the full version (`0.1.0`), the minor version (`0.1`, the compose default) and `latest`; set `HERDLAKE_IMAGE` to use another one.
- **Health check.** The image's `HEALTHCHECK` calls `/healthz` on port `HERDLAKE_HEALTH_PORT` (default 8080), which must be the port of `server.listen` inside the container. Set it when your configuration listens elsewhere, for example `docker run -e HERDLAKE_HEALTH_PORT=9000`.
- **Your own sources.** The configuration is `deploy/demo/herdlake.toml`, mounted at `/etc/herdlake/herdlake.toml`. Edit it (or mount your own) to add real sources. Commands run inside the container (`docker compose ... exec herdlake herdlake <command>`) read it without `-c`.

### Build from source

`deploy/compose.build.yml` builds the image as `herdlake:local` instead of pulling it. The build needs about 10 GB of free disk and about 4 GB of free memory in the Docker VM:

```sh
docker compose -f deploy/compose.yml -f deploy/compose.build.yml --profile demo up -d --build
```

The build compiles the bundled DuckDB with 2 parallel jobs by default, which peaked at about 3.7 GB of memory in the Docker VM. One job per core ran an 8 GB Docker VM out of memory and the kernel killed unrelated containers. Raise the job count with `HERDLAKE_BUILD_JOBS` (compose) or `--build-arg CARGO_BUILD_JOBS=<n>` (plain `docker build -f deploy/Dockerfile -t herdlake:local .`) only when about 2.5 GB per job are free (`docker info --format '{{.MemTotal}}'` shows the VM's memory).

Building the image from source (`docker compose ... build`, base images already cached, default 2 compile jobs) took 2483 s, of which the cargo step was 2442 s, while the shared machine's load average was 54 to 140; an earlier build on the same machine at lower load took 1133 s.

## How it works

**Push.** With the TypeScript SDK, your Worker, Durable Object or Node process wraps its database binding or client. After a write the SDK wakes the server (`POST /v1/ingest`), and the server answers with the SQL to run next: read the captured changes, clean up the committed ones, install triggers, page through a snapshot, compare the schema. The SDK runs that SQL on your database and sends the raw result back; all SQL comes from the server, so the SDK carries none of its own. A write usually costs two HTTP round trips, and the server answers `idle` only once the changes the session read are committed to the lake. Measured locally: from a write to query visibility p95 1.0 s.

**Poll.** For D1 (through the Cloudflare HTTP API) and libSQL (over HTTP) the server can read the change tables itself. Discovery finds new databases by name pattern (D1) or takes the configured list (libSQL). A database that just had changes is read again after `min_interval_ms` (1 s); every empty read doubles the interval up to `max_interval_s` (300 s). D1 polling stays within a share (`api_share`, 80%) of the account's API limit, and the status page says when that share cannot keep the poll period and pushing is the better fit. A push source with platform credentials also polls slowly (every `max_interval_s`) while no SDK is connected, as a fallback.

**Lake.** Each source is a DuckLake schema; each source table has a current-state table and an append-only change log, keyed by database and primary key (or rowid). Changes of all databases are buffered and committed about once a second into small segment tables in one DuckLake transaction, together with the read positions, so a crash resumes exactly where the lake left off. A background thread folds the segments into the change logs and state tables every 5 s, flushes inlined rows to Parquet after 50,000 rows per table, rewrites files with many deletes, merges small files and expires old snapshots. The lake catalog lives in PostgreSQL, the Parquet files in a local directory or S3-compatible storage. Only one `serve` writes to a lake: it holds a PostgreSQL advisory lock and a writer token that every commit checks.

**Query.** The query engine is its own DuckDB instance with its own threads, memory limit and timeout. It reads the lake read-only and merges the changes still in the memory buffer, so a query sees a change about as soon as it is read from the source, not only after the commit. User SQL is checked against a syntax-tree allowlist (only `SELECT`, only the source views) and runs in an engine that cannot read other files, reach the network or change settings.

**Iceberg.** Optionally, every `interval_s` (300 s) the committed and folded lake is published to an Iceberg REST catalog: per source table, a current-state table replaced whole when it changed and a change table appended batch by batch. DuckDB writes the Parquet files; Herdlake writes the manifests itself and commits them with a conditional REST commit, so no delete files are ever produced. Publishing failures are recorded and retried next round; they never stop ingest or queries.

## Sources

Every source is a `[[source]]` table with a unique `name` (it becomes the query schema), a `kind` (`d1`, `do`, `libsql`, or `sqlite` for local files) and a `mode` (`poll`, the default, or `push`). Each database is one tenant: by default the tenant id is the database name; `tenant = { map = "public.tenants" }` reads it instead from a PostgreSQL table `(db TEXT, tenant TEXT)` in the catalog database (a database without a row there uses its name, with a warning in the registry). Optional `columns = { "orders.total" = "DOUBLE" }` forces a lake type per column (`BIGINT`, `DOUBLE`, `VARCHAR` or `BLOB`). The full list of fields is in [Configuration reference](#configuration-reference).

For every source kind:

- **Capture.** `install` (poll) or the SDK's first connection (push) creates `_herdlake_changes` and `_herdlake_meta` in your database and three triggers per table. The triggers read the current row back (so your own triggers' changes are included), encode every value with its SQLite storage class, and log rows over 900 KB by key only (the row is read back at poll time). If the change table reaches 100,000 rows or 512 MiB (for example while Herdlake is down for long), capture stops instead of growing further and the database gets a full snapshot when Herdlake catches up. The triggers never make your write fail.
- **Types.** The lake uses BIGINT, DOUBLE, VARCHAR and BLOB only. Clear declared types map directly; unclear ones (DATETIME, BOOLEAN, NUMERIC, none) take the type of the first values seen. All tenants share one column type per column name. A value that does not fit is NULL in its column and kept in `_hl_mismatch`; the status page counts such rows, and `herdlake retype` changes the type later.
- **Schema changes.** Adding tables and columns needs nothing. Dropping or renaming a column, or anything that rebuilds a table, needs the migration wrapper (`herdlake migrate` for polled sources, the SDK's `migrate()` for pushed ones): SQLite cannot drop a column that the triggers reference.
- **Deleted databases.** A polled database that the platform says no longer exists (both its own existence check and the latest successful listing) is marked deleted; its rows stay in the lake and in queries until `herdlake purge`. If it comes back, it syncs again.

### D1, polled

```toml
[[source]]
name = "app"
kind = "d1"
mode = "poll"
account_id = "${CF_ACCOUNT_ID}"
api_token = "${CF_API_TOKEN}"   # D1 read and write on the account
match = "tenant-*"              # glob over D1 database names
auto_install = false            # true: serve installs capture on new matches itself
# api_share = 0.8               # share of the account's API limit (1200 requests / 5 min)
# max_interval_s = 300
```

Then `herdlake install -c herdlake.toml --source app` installs the triggers and registers the matching databases, and `herdlake serve` takes their first snapshots. New databases that match later are listed as not installed on the status page until you run `install` again, unless `auto_install = true`.

Limits:

- Polling uses the Cloudflare API, which allows 1200 requests per 5 minutes per user. With one request per database per round, 1000 idle databases take about 4 minutes per round and 10,000 about 42 minutes; busy databases go first. Use push when that is too slow.
- After the triggers are installed, D1's `meta.changes` and `rows_written` include the rows the triggers write: code that checks `changes === 1` breaks. Check `changes > 0` or use `RETURNING`. SQLite's own `changes()` and `last_insert_rowid()` are not affected by the triggers; D1's `meta.last_row_id` was not tested. Every write also bills about 2 more rows written and a few more rows read, and the cleanup of captured changes bills writes too.
- D1 does not allow reading `schema_version`, so schema changes are detected by the count and total length of `sqlite_schema`, plus a full schema read every `schema_check_interval_s` (3600 s). A change that keeps both numbers equal is found within an hour, then that table is snapshotted again.
- Integers above 2^53 lose precision when read through the D1 HTTP API.
- Rows read back by key (large rows, rows a `REPLACE` removed) are fetched 50 keys per statement but not split by response size, so many very large rows at once can exceed D1's response limit.
- A database idle for long is read every `max_interval_s` (300 s): its first new write can take that long to show up. Lower `max_interval_s` (at the cost of API calls) or push.

### D1, pushed

```toml
[server]
listen = "0.0.0.0:8080"
push_token = "${HERDLAKE_PUSH_TOKEN}"   # at least 16 bytes, shared by all push sources

[[source]]
name = "app"
kind = "d1"
mode = "push"
# Optional fallback: with credentials the server also polls each database
# every max_interval_s while no SDK is connected. The SDK's `db` must then
# be the D1 database name.
# account_id = "${CF_ACCOUNT_ID}"
# api_token = "${CF_API_TOKEN}"
```

The Worker wraps its binding with the SDK (see [TypeScript SDK](#typescript-sdk)). Connecting is consent: the first time the SDK connects a database, the server installs the triggers and takes a snapshot; `install` and `uninstall` refuse push sources (exit 2). Push sources only sync databases the SDK has connected or the registry already knows; they ignore `match` and `auto_install`.

Limits:

- A push source without credentials has no fallback: a database syncs only while its SDK runs (after writes, or `sync()` from a cron trigger). The status page highlights such sources.
- A Worker session lasts at most 25 s (`waitUntil` allows 30 s): the first snapshot of a large database takes several sessions, driven by writes, the fallback poll or `sync()` from a cron.
- The `meta.changes` and billing notes of polled D1 apply.

### Durable Objects

```toml
[[source]]
name = "rooms"
kind = "do"
mode = "push"   # the only mode: a Durable Object cannot be reached from outside
```

Each SQLite-backed Durable Object is one database (its id is the database name unless the SDK says otherwise). The SDK wraps `ctx.storage.sql`, wakes the server once from the constructor and after every write, and retries failed or unfinished sessions from an alarm.

Limits:

- Push only, no fallback poll.
- Objects that were never woken run no code, so their existing data never reaches the lake: define `herdlakeWake()` and call `wakeAll` once with their ids after adding the SDK.
- Your `alarm()` must call `hl.alarm()`: the SDK schedules its retry alarm only when the object has no alarm of its own, and never moves yours.
- `deleteAll()` removes the trigger tables too; the next write connects the object again and the server takes a full snapshot.
- A session lasts at most 5 minutes and is continued by the alarm.

### Turso and libSQL

```toml
[[source]]
name = "turso"
kind = "libsql"
mode = "poll"   # or "push" through the SDK, with these databases as the fallback
databases = [
  { name = "main", url = "https://main-org.turso.io", token = "${TURSO_TOKEN}" },
  { name = "eu", url = "https://eu-org.turso.io", token = "${TURSO_EU_TOKEN}" },
]
```

Polling uses the libSQL HTTP protocol (Turso, `sqld`, or a libSQL server you run). `install` installs capture on every listed database.

Limits:

- Databases must be listed in the configuration. Discovering Turso databases by name needs a Turso Platform API token and is not implemented; libSQL databases are never marked deleted automatically.
- Tested against a real Turso database with a single-database token and against `libsql-server` in a container.

### Local SQLite files (development and tests)

`kind = "sqlite"` with `path` (a directory with one file per database) and `match` polls local files. It exists for development, tests and the compose demo, not for production.

## TypeScript SDK

`@herdlake/sdk` (in `sdk/typescript`, Apache-2.0) is not published to npm yet: build it with `npm install && npm run build` in that folder and depend on the folder. Its own README has the full API; the essentials:

```ts
// D1 in a Worker
import { d1 } from "@herdlake/sdk";

const hl = d1(env.DB, ctx, { url: env.HERDLAKE_URL, token: env.HERDLAKE_TOKEN, source: "app", db: "main", tenant: "acme" });
await hl.db.prepare("INSERT INTO orders (item) VALUES (?)").bind("book").run();
```

```ts
// A Durable Object
import { DurableObject } from "cloudflare:workers";
import { durableObject, wakeAll } from "@herdlake/sdk";
import type { DurableObjectHandle } from "@herdlake/sdk";

export class Room extends DurableObject<Env> {
  hl: DurableObjectHandle;
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.hl = durableObject(ctx, { url: env.HERDLAKE_URL, token: env.HERDLAKE_TOKEN, source: "rooms" }); // db: ctx.id.toString()
  }
  post(text: string) { this.hl.sql.exec("INSERT INTO messages (text) VALUES (?)", text); }
  async alarm() { await this.hl.alarm(); /* your own alarm work */ }
  herdlakeWake() { return this.hl.sync(); }
}
// once, for objects created before the SDK: await wakeAll(env.ROOM, ["room-1", "room-2"]);
```

```ts
// Turso or libSQL in Node
import { createClient } from "@libsql/client";
import { libsql } from "@herdlake/sdk";

const hl = libsql(createClient({ url: process.env.TURSO_URL!, authToken: process.env.TURSO_TOKEN }), { url: process.env.HERDLAKE_URL!, token: process.env.HERDLAKE_TOKEN!, source: "turso", db: "main" });
await hl.client.execute({ sql: "INSERT INTO orders (item) VALUES (?)", args: ["book"] });
await hl.sync(); // short-lived processes wait for the session
```

- **Sessions.** One session runs jobs until the server answers `idle` (committed) or until its limit: 25 s in a Worker, 5 minutes in a Durable Object (continued by its alarm, 5 s doubling to 5 minutes), 60 s in Node (call `sync()` again). The SDK's request timeout is 12 s. Errors never reach your writes: wake and session failures are swallowed and logged.
- **503 and retries.** When the server is stopping, its work on the database failed, the commit takes longer than 10 s, or a result arrives that it no longer waits for, it answers 503 and the SDK retries with a wake (Durable Objects from the alarm, D1 and libSQL on the next write or `sync()`). A database that keeps failing is retried at most once per 4 s.
- **Migrations.** Adding tables and columns needs nothing. Wrap dropping or renaming a column: `await hl.migrate(async () => { await env.DB.exec("ALTER TABLE orders DROP COLUMN note"); })` (use the raw binding inside). It pauses the server's jobs for the database (up to `server.pause_ttl_s`), drops the triggers, runs your function, resumes and wakes the server, which reinstalls the triggers and snapshots every table. Do not call `migrate()`, `uninstall()` or await `sync()` inside it. Workers need the `nodejs_compat` flag (the SDK uses `AsyncLocalStorage` to catch nested calls).
- **Uninstall.** `await hl.uninstall()` marks the database not installed on the server, then drops the triggers. Any later write through the SDK connects it again; remove the wrapper to stop for good.
- **Which calls wake the server.** D1: `run()`, `all()` and `batch()` when D1 reports a change; `first()` and `raw()` when the statement does not start with `SELECT`, `WITH`, `PRAGMA` or `EXPLAIN`, so a `WITH ... INSERT` through `first()` or `raw()` does not wake it; `exec()` always. Durable Objects: `sql.exec()` by the same first-keyword rule, so a multi-statement string that starts with `SELECT` and writes later does not wake it. Call `notify()` after such writes. libSQL: `execute`, `batch`, `executeMultiple`, `transaction` (on commit) and `migrate`.
- **Sharing.** Handles of one D1 database in one isolate share one session, which keeps the first handle's options. A Durable Object's `migrate()` runs two sessions.
- **Address.** The SDK sends the push token with every request, so the server URL must be `https` (plain `http` only for `127.0.0.1`, `::1` and `localhost`); a wrong URL throws when the handle is created, never on a write. Keep the token in a Worker secret.

## Querying

Queries need `server.query_token` (at least 16 bytes, different from the other tokens); without it `/v1/query` answers 404 and the Postgres protocol port is not opened.

**Schemas and views.** Each source is a schema named after it. Each source table has two views: `<source>.<table>` with the current state and `<source>.<table>_changes` with the change log. Table names must be qualified with the schema; internal schemas (starting with `_`) and the lake catalogs (`lake`, `system`, `temp`) cannot be queried.

- `<table>` columns: your columns, then `_hl_tenant`, `_hl_db`, `_hl_seq` (the change's sequence number in its database), `_hl_committed_at` (UTC; NULL for rows still in the buffer) and `_hl_mismatch` (JSON of the original values that did not fit their column, else NULL). Tables without a primary key also have `_hl_rowid`.
- `<table>_changes` columns: `_hl_tenant`, `_hl_db`, `_hl_seq`, `_hl_batch` (NULL for buffered changes), `op`, `pk`, `cols`, `row`, `schema_ver`, `ts`, `_hl_committed_at`. Snapshot rows go only to the state table; a snapshot swap adds one `reset` row per database and table.
- Consistency: a query sees committed data plus the buffer, deduplicated by `_hl_seq`, so consecutive queries of one client never see a row go back to an older value.
- Rows of deleted (not purged) databases stay in the views.
- `PIVOT` is refused (it cannot be checked); use conditional aggregation.

**HTTP.** `POST /v1/query` with `Authorization: Bearer <query_token>` and the body `{"sql": "..."}`. The answer is `{"columns": [{"name": ..., "type": ...}], "rows": [[...]], "truncated": false}`; with `Accept: application/vnd.apache.arrow.stream` it is an Arrow IPC stream. Status codes: 200 success; 400 SQL refused or failed (`{"error": "..."}`); 401 wrong token; 404 queries off; 408 timeout (`query.timeout_s`); 413 body over `server.max_body_bytes` or SQL over `query.max_sql_bytes`; 429 `query.max_concurrency` queries running (with `Retry-After: 1`, nothing is queued); 500 internal error (the result could not be encoded or the query panicked); 503 cancelled (the client went away or `serve` is stopping).

**`as_of`.** A JSON result that reads a source also says when that data was read: `"as_of": {"overall": "2026-12-22T01:02:03.456Z", "sources": {"shop": "2026-12-22T01:02:03.456Z"}}`, in UTC to the millisecond. A source's time is the start of the last read of its oldest database whose changes the lake has committed: the lake holds every database of the source at least as it was then. It is `null` while one of the source's databases (pending, snapshotting, live or in error) has no such read yet, such as one that never installed or whose first snapshot is not swapped in, and while `serve` starts; `overall` is the oldest of `sources`, `null` once one of them is. A database that cannot be read keeps its last time, so the time only ever says how old the data may be. Rows the ingest has read but not committed show in results before their time does. Times survive a restart (the registry keeps them). An Arrow result carries `overall` in the header `Herdlake-As-Of` when it has one. A query of the catalog views only, or of no table, has no `as_of`; the Postgres protocol does not send it.

**`max_rows`.** A result over `query.max_rows` (100,000) rows is cut: JSON says `"truncated": true`, Arrow sets the header `Herdlake-Truncated: true`, and the Postgres protocol sends the first `max_rows` rows and then the error 54000 (`result exceeds query.max_rows`), so a client never takes a cut result for a whole one. Exactly `max_rows` rows is not over.

**Postgres protocol.** `serve` listens on `server.pg_listen` (default `127.0.0.1:5433`). Authentication is SCRAM-SHA-256: the password is the query token; user and database names are not checked (use `herdlake`). There is no TLS, so turn SSL off in the client or put a TLS proxy in front. `SET`, `RESET`, `BEGIN`, `COMMIT`, `ROLLBACK` and similar session statements succeed without effect; every other statement goes through the same checks and limits as HTTP. Error codes: refused 42000, failed XX000, timeout or cancel 57014, too many queries 53300. At most 64 connections; a connection must authenticate within 10 s. CancelRequest cancels the running query.

```sh
psql "host=127.0.0.1 port=5433 user=herdlake dbname=herdlake sslmode=disable"   # password: the query token
herdlake query -c herdlake.toml "SELECT _hl_tenant, count(*) FROM app.orders GROUP BY 1"
```

**Metabase** (tested with v0.66.2): add a PostgreSQL database with host and port of `pg_listen`, database name `herdlake`, user `herdlake`, password the query token, SSL off (or connect to the TLS proxy with SSL on). Sync finds every `<source>.<table>` and `<table>_changes` view with correct field types; `_hl_committed_at` is a timestamp without time zone holding UTC.

**Grafana** (tested with 13.4.0): add a PostgreSQL data source with the same host, port, database `herdlake`, user `herdlake`, password the query token, TLS/SSL mode `disable` (or the TLS proxy). Time series group by `_hl_committed_at` (UTC).

External DuckDB or dbt-duckdb can also attach the DuckLake catalog directly (read-only); they do not see the roughly one second of changes still in the buffer.

## Iceberg

```toml
[iceberg]
uri = "https://catalog.example.com/api/catalog"   # Iceberg REST catalog
warehouse = "my-warehouse"
token = "${ICEBERG_TOKEN}"     # optional Bearer token
# namespace_prefix = ""
# interval_s = 300             # 60 to 86400
# snapshot_retention_s = 86400 # at least interval_s

[iceberg.s3]                   # where the Iceberg data files go; [lake.s3] is used without it
key_id = "${ICEBERG_S3_KEY}"
secret = "${ICEBERG_S3_SECRET}"
endpoint = "s3.example.com"
```

Examples for three hosted catalogs (not yet tested, see below):

```toml
# Cloudflare R2 Data Catalog: a Bearer token.
[iceberg]
uri = "https://catalog.cloudflarestorage.com/<account id>/<bucket>"
warehouse = "<account id>_<bucket>"
token = "${R2_CATALOG_TOKEN}"

[iceberg.s3]
key_id = "${R2_KEY_ID}"
secret = "${R2_SECRET}"
endpoint = "<account id>.r2.cloudflarestorage.com"
region = "auto"
url_style = "path"
```

```toml
# AWS Glue: SigV4, and `location` says where the tables go.
[iceberg]
uri = "https://glue.us-east-1.amazonaws.com/iceberg"
warehouse = "<account id>"
auth = "sigv4"
signing_name = "glue"
signing_region = "us-east-1"
location = "s3://<bucket>/iceberg/"

[iceberg.s3]
key_id = "${AWS_ACCESS_KEY_ID}"
secret = "${AWS_SECRET_ACCESS_KEY}"
region = "us-east-1"
```

```toml
# Amazon S3 Tables: SigV4, and S3 Tables maintains the tables itself.
[iceberg]
uri = "https://s3tables.us-east-1.amazonaws.com/iceberg"
warehouse = "arn:aws:s3tables:us-east-1:<account id>:bucket/<table bucket>"
auth = "sigv4"
signing_name = "s3tables"
signing_region = "us-east-1"
cleanup = false

[iceberg.s3]
key_id = "${AWS_ACCESS_KEY_ID}"
secret = "${AWS_SECRET_ACCESS_KEY}"
region = "us-east-1"
```

Without an `[iceberg]` section nothing is published. With it, `serve` publishes every `interval_s` (the first pass one interval after the start), and `herdlake publish` runs one pass at once, whether `serve` runs or not.

- **Names and columns.** Each source becomes the namespace `namespace_prefix` + source name. Each source table becomes two Iceberg v2 tables, unpartitioned: `<table>` (current state, the columns of the query view: your columns plus `_hl_tenant`, `_hl_db`, `_hl_seq`, `_hl_committed_at`, `_hl_mismatch`, and `_hl_rowid` for rowid tables) and `<table>_changes` (the columns of the change log view). Only committed and folded data is published, never the buffer.
- **Current state.** Replaced whole (`overwrite`) when it changed. Its snapshot property `herdlake.marker` is `"<max batch>:<last swap>:<rewrites>"`: the change log's newest batch, the highest DuckLake row id of the source's swapped-in (`finished`) snapshot rows in `_herdlake.snapshots` (`-1` before the first swap; every swap inserts a new row, so a swap that adds no batch still changes the marker) and the lake's rewrite counter (`retype` and `purge` bump it). A pass with an unchanged marker and unchanged columns skips the table.
- **Change table.** Appended. Its snapshot properties hold the watermark, written in the same conditional commit as the data: `herdlake.batch` (the newest batch covered), `herdlake.row` (the newest change log DuckLake row id taken) and `herdlake.snaps` (the newest `_herdlake.snapshots` row id seen). A pass appends the batches after `herdlake.batch` plus any `reset` rows that a snapshot swap wrote at an already published batch. So a late `reset` row is appended after rows with higher batches: do not assume the change table is ordered by `_hl_batch`.
- **Commits.** Each Iceberg table is committed on its own with `assert-table-uuid` and `assert-ref-snapshot-id`, so a concurrent publisher gets a 409 and retries next round instead of overwriting. The two tables of one source table are not updated atomically together: a reader can briefly see the new state with the old change table or the reverse. No commit ever writes delete files.
- **Schema evolution.** A new lake column adds a schema and makes it current in the same commit. A column changed by `retype` gets a new field id under the same name (dropped and added).
- **Cleanup.** After each successful commit, snapshots older than `snapshot_retention_s` expire (the current one and any referenced by a branch or tag stay) and the files only they used are deleted. Herdlake's files are named `hl-...`; unreferenced `hl-` files older than an hour (from interrupted passes) are deleted as orphans. Only `hl-` files under the table's location are ever deleted.
- **Change retention.** With `maintenance.changes_retention_days`, each pass drops whole change table files whose every row is older than the cutoff (by the file's upper bound of `_hl_committed_at`) with a `delete` commit; a file spanning the cutoff stays until all of it expires.
- **Failures.** A failed pass is logged and shown per table on the status page (last success, last error) and in `herdlake_publish_errors_total`; the next pass catches up without losing or repeating rows. A pass still running when the next is due makes that one skip. Ingest and queries are never affected.
- **Resources.** Each pass opens its own DuckDB instance with 2 threads and half of `lake.memory_limit`, which may spill to a temporary directory, so a large full-state copy does not starve the ingest. A full-state copy reads the lake without holding one lake snapshot for its whole length: a copy that takes longer than `maintenance.snapshot_retention_s` (1 hour) can find files deleted by snapshot expiry, fail, and fail again every pass. On a very large table, raise `snapshot_retention_s` above the copy time.
- **Authentication.** `auth = "bearer"` (the default) sends `token` when there is one. `auth = "sigv4"` signs every catalog request with the keys of `[iceberg.s3]` (`key_id`, `secret`, `session_token`) for `signing_name` and `signing_region`.
- **Location and cleanup.** `location` chooses where new tables go, for a catalog that has no default place for them. With `cleanup = false` nothing is expired, deleted or listed (for a catalog that maintains its tables itself), and `purge` does not work with `cleanup = false`: it fails when it gets to replacing the Iceberg tables.
- **Purge and retype.** They take an exclusive PostgreSQL advisory lock that publish passes take shared: a pass that cannot get it is skipped (`publish skipped: purge or retype running`). `purge` replaces every Iceberg table of the source and deletes all older snapshots and files. When that step fails (an unreachable catalog, say), the purged databases stay `purging` until `purge` is run again with the same arguments, so they cannot come back as new databases while the Iceberg tables still hold their rows.
- **Change tables published by older builds.** Before the fix of the late `reset` row, a change table could miss the `reset` rows of snapshots that finished after their start batch was published. Those rows are not added afterwards; a full rewrite recovers them (drop the Iceberg tables and let the next pass publish them again, or `purge`).
- **Tested with** the Apache Iceberg REST fixture and SeaweedFS, read back with PyIceberg. Not tested against R2 Data Catalog, AWS Glue or S3 Tables (snapshot expiry and manifest merging there are unverified); the hosted version's smoke tests will cover those three.
- **Upgrading DuckDB or DuckLake.** The change table watermark relies on DuckLake row ids being assigned in commit order and kept through flushes, merges, rewrites and snapshot expiry. That was verified on the pinned versions (DuckDB 2.0.1, ducklake extension 08089b16dc), not promised by the DuckLake format: rerun the `iceberg` and `crash` test suites after upgrading.

### PostgreSQL catalog

With `catalog = "postgres"` Herdlake keeps the catalog itself, in the tables of the Iceberg JDBC catalog in a PostgreSQL database, so Spark's JDBC catalog, Trino's JDBC catalog and PyIceberg's `SqlCatalog` read the tables without a REST service.

```toml
[iceberg]
catalog = "postgres"
connection = "postgresql://herdlake:${ICEBERG_PG_PASSWORD}@db.example.com:5432/lake?sslmode=verify-full&options=-c%20search_path%3Diceberg"
catalog_name = "herdlake"          # the catalog_name of every row
location = "s3://my-bucket/iceberg/" # metadata and data files go below it

[iceberg.s3]
key_id = "${ICEBERG_S3_KEY}"
secret = "${ICEBERG_S3_SECRET}"
endpoint = "s3.example.com"
```

Herdlake never creates the catalog tables: run this SQL once (it is idempotent). The tables are named without a schema, so the connection's `search_path` decides where they are; the SQL puts them in the schema `iceberg`, and `options=-c search_path=iceberg` in the connection string (URL-encoded above) points there. Publishing fails with an error naming `iceberg_tables` when they are missing.

<!-- pg-catalog-tables -->
```sql
CREATE SCHEMA IF NOT EXISTS iceberg;

CREATE TABLE IF NOT EXISTS iceberg.iceberg_tables (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_location VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),
    iceberg_type VARCHAR(5),
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg.iceberg_namespace_properties (
    catalog_name VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    property_key VARCHAR(255) NOT NULL,
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_name, namespace, property_key)
);
```

To share the tables between several writers that must not see each other's catalogs, give each its own role, use the role name as its `catalog_name`, and add row-level security, so a role sees and changes only the rows whose `catalog_name` is its own name. The policies bind every role except the tables' owner (and superusers and roles with `BYPASSRLS`), so run this SQL as the role that must read every catalog, and let the writers connect as other roles. It creates a missing policy and never drops one, so running it again while writers are connected never leaves a table with row-level security and no policy (which would hide every row from them).

<!-- pg-catalog-rls -->
```sql
ALTER TABLE iceberg.iceberg_tables ENABLE ROW LEVEL SECURITY;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_policies
                   WHERE schemaname = 'iceberg' AND tablename = 'iceberg_tables' AND policyname = 'catalog_owner') THEN
        CREATE POLICY catalog_owner ON iceberg.iceberg_tables
            USING (catalog_name = current_user) WITH CHECK (catalog_name = current_user);
    END IF;
END $$;

ALTER TABLE iceberg.iceberg_namespace_properties ENABLE ROW LEVEL SECURITY;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_policies
                   WHERE schemaname = 'iceberg' AND tablename = 'iceberg_namespace_properties' AND policyname = 'catalog_owner') THEN
        CREATE POLICY catalog_owner ON iceberg.iceberg_namespace_properties
            USING (catalog_name = current_user) WITH CHECK (catalog_name = current_user);
    END IF;
END $$;
```

Each writer role then needs `GRANT USAGE ON SCHEMA iceberg TO <role>` and `GRANT SELECT, INSERT, UPDATE, DELETE ON iceberg.iceberg_tables, iceberg.iceberg_namespace_properties TO <role>`.

- **Commits.** A commit reads the metadata file `metadata_location` points to, applies the same requirements and updates a REST catalog would get, writes the result as a new `<location><namespace>/<table>/metadata/NNNNN-<uuid>.metadata.json` and swaps the row with `UPDATE ... WHERE metadata_location = <the file read>`. When the row moved on meanwhile, the new file is deleted and the commit fails like a REST catalog's 409; the next pass starts again from the new state. A namespace is a row `exists = true` in `iceberg_namespace_properties`, plus `location`.
- **Metadata files.** Nothing on the server deletes old metadata files, so with `cleanup = true` Herdlake keeps the newest 10 of each table (the current one and the nine its metadata log names) and deletes the older ones after each commit. With `cleanup = false` they all stay.
- **Connections.** One connection, counted in `lake.catalog_max_connections` (the catalog usually shares the lake catalog's role and its connection limit).

Reading with PyIceberg (`pip install "pyiceberg[pyarrow,sql-postgres]"`), with the same `catalog_name`:

```python
from pyiceberg.catalog.sql import SqlCatalog

catalog = SqlCatalog(
    "herdlake",  # the catalog_name
    uri="postgresql+psycopg2://reader:secret@db.example.com:5432/lake?options=-c%20search_path%3Diceberg",
    **{
        "s3.endpoint": "https://s3.example.com",
        "s3.access-key-id": "...",
        "s3.secret-access-key": "...",
    },
)
print(catalog.load_table("app.orders").scan().to_arrow().num_rows)
```

Reading with Spark: the JDBC catalog's name is its `catalog_name`, so name the Spark catalog after it, and use the V1 schema (with `iceberg_type`):

```properties
spark.sql.catalog.herdlake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.herdlake.type=jdbc
spark.sql.catalog.herdlake.uri=jdbc:postgresql://db.example.com:5432/lake?currentSchema=iceberg
spark.sql.catalog.herdlake.jdbc.user=reader
spark.sql.catalog.herdlake.jdbc.password=secret
spark.sql.catalog.herdlake.jdbc.schema-version=V1
spark.sql.catalog.herdlake.warehouse=s3://my-bucket/iceberg/
spark.sql.catalog.herdlake.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.herdlake.s3.endpoint=https://s3.example.com
```

Then `SELECT * FROM herdlake.app.orders`. Only the PyIceberg reader is tested.

## CLI reference

Every command takes `-c`/`--config` (default `herdlake.toml`). `-c env:NAME` reads the whole configuration, as TOML text, from the environment variable `NAME` instead of a file, for platforms that hand a process its settings that way; `${VAR}` references in it are replaced the same way, and an unset `NAME` is a configuration error (exit code 2). Exit codes for all commands: **0** success; **1** error, or differences found (`verify`); **2** usage or configuration error; **3** another process holds the lake's writer lock (usually a running `serve`). **4** `serve --until-caught-up` reached `--max-run-s` before it caught up. Logs go to stderr; `HERDLAKE_LOG` sets the filter (default `info`, with PostgreSQL client notices at `warn`).

**`herdlake serve`** runs everything until SIGTERM or Ctrl-C: the ingest (push endpoint, polling, commits, background maintenance), the query servers, the status routes and the Iceberg publisher. It always listens on `server.listen` (`/healthz` needs no token; `/v1/ingest` answers 401 to every request when there are no push sources, since no push token matches). It listens as soon as it holds the lake's writer lock and can read the lake, and starts the sync behind that: until the log says `herdlake is serving` (and `starting` in `/v1/status` turns false), queries answer from what the lake held at the last stop, and SDK requests are held for up to 10 s, then get a 503 that the SDK retries. Only the very first start, which creates the lake, listens after the sync is up. It exits 3 when another `serve` holds the lake; 2 when a column type in `[source].columns` differs from the lake (run `herdlake retype` first); 1 when started with a query token from inside the local `lake.data_path`.

**`herdlake serve --until-caught-up [--max-run-s N]`** stops by itself once it caught up: every polled source was listed, every database being synced (pending, snapshotting, live or in error) is live and had a read that started after the start committed (push sources only need their snapshots done: their SDKs decide when they are read), no snapshot is requested, running or waiting for its swap, and nothing is buffered. It then stops the way SIGTERM does (with the stop's maintenance round when one is due) and exits 0. After `N` seconds (1 to 3600, default 120) it stops anyway and exits 4, logging what was behind, such as `files/db03 (snapshotting)`; a first snapshot too long for one run goes on where it stopped in the next. Meant for running `serve` now and then, from a scheduler, instead of all the time. It answers queries while it runs. `--max-run-s` without `--until-caught-up` is a usage error (exit 2).

**`herdlake serve --query-only`** answers queries (HTTP and Postgres protocol) and serves the status routes over the lake as the last run left it, and syncs nothing: no source is read, no capture is installed, nothing is committed, maintained or published. `/v1/ingest` answers 503 with `{"error": "syncing is stopped", "retry_at_ms": ...}` (6 hours ahead; the SDKs keep their cursor and come back then), `/v1/admin/publish` answers 409, and `/v1/status` reports `"mode": "query-only"` (`"sync"` otherwise). A lake that does not exist yet is not created: queries fail with `the lake has no tables yet`. Any other failure to open the lake (catalog or storage unreachable, a damaged catalog) ends the run with exit code 1 and the cause in the log, instead of answering as if the lake were empty. It holds the writer lock like `serve` (exit 3 when another `serve` holds it) and stops on SIGTERM or Ctrl-C. Meant for a workspace whose syncing is stopped, such as one over its plan's limits. With `--until-caught-up` it is a usage error (exit 2).

**`herdlake install [--source S [--db D]]`** installs capture on the source's databases (all listed, or one) and registers them; `serve` takes the first snapshot. It refuses push sources (exit 2); without `--source` it refuses when any configured source is a push source, so mixed configurations must name the source. A database installed again after an uninstall gets a snapshot request. Exits 1 if any database failed. It does not need the writer lock.

**`herdlake uninstall [--source S [--db D]]`** drops the triggers (the `_herdlake_changes` and `_herdlake_meta` tables stay) and marks the databases not installed; the lake keeps their data. It needs the writer lock, so stop `serve` first (exit 3 otherwise). It refuses push sources like `install` (use the SDK's `uninstall()`). With `auto_install = true`, the next `serve` installs capture again.

**`herdlake sync --source S --db D [--table T ...]`** asks the running `serve` for a new snapshot of a database (all tables, or the named ones). It needs a running `serve` (exit 1 otherwise) and an installed database. For push sources the snapshot starts the next time the SDK connects.

**`herdlake query "SQL"`** runs the SQL on the running `serve` over HTTP and prints an aligned table. Needs `server.query_token` (exit 2 without) and a running `serve` (exit 1 when unreachable); a fixed port in `server.listen`.

**`herdlake status`** with a running `serve` and `server.admin_token` prints a summary of `/v1/status` (sources, buffer, commits, queries, problems). Otherwise it reads the registry and prints the databases per source and status, the ones not installed and the ones in error, plus `serve: not running` or `serve: running (set server.admin_token for live status)`. A refused token or a failed status read falls back to the registry. Exits 0, or 1 when the registry cannot be read.

**`herdlake verify --source S [--db D] [--table T] [--repair] [--api-share F]`** compares the source databases with the lake's committed state, read-only and without the lock: each table is read page by page by primary key (the snapshot SQL) and values are converted to the lake column type first, so `_hl_mismatch` rows compare equal to their originals. Keys that differ are read again after `3 * commit_interval_ms + fold_interval_ms`; only keys that still differ (and were not being written meanwhile) count. It prints one line per database and table with missing, extra and different counts and at most 5 keys each (keys only, never values), plus the databases it skipped (databases that are unregistered, have no capture installed, are marked deleted or are no longer listed by the source; `--db D` naming such a database exits 2 instead). Exits 1 when anything differs. `--repair` also writes a snapshot request for every database and table that differs (needs a running `serve`). D1 uses at most `--api-share` (0.1) of the API limit. Push sources without platform credentials and Durable Object sources are refused (exit 2): reconnect them with the SDK, then `herdlake sync`.

**`herdlake retype --source S --table T --column C`** changes the lake type of a column to the type `[source].columns` gives it (`"T.C" = "BIGINT"`). Exit 2 when the configuration has no such entry, the type is already that, or the table has a requested or running snapshot; exit 3 while `serve` runs. It folds the table's segments, then in one DuckLake transaction converts the column in the state table, both segments and the snapshot staging table: values that do not fit the new type become NULL with the original in `_hl_mismatch`, values in `_hl_mismatch` that now fit move back into the column. It prints the converted, moved and recovered counts. Running it again after a crash completes it.

**`herdlake purge --source S (--db D | --tenant T) [--yes]`** erases a database, or every database of a tenant, from the lake for good. The databases must be uninstalled or marked deleted first (exit 2 otherwise, with the command to run); `serve` must be stopped (exit 3). It prints the rows per table and asks you to type the database or tenant name; without a terminal and without `--yes` it exits 2. It marks the databases `purging` in the registry, deletes the rows from the state tables, change logs, segments, snapshot staging and read positions, rewrites every file that held them, expires all lake snapshots and deletes the old files, clears the catalog statistics that could still show purged values (DuckLake's column statistics of the internal tables, PostgreSQL's statistics of the affected catalog tables), replaces the source's Iceberg tables and deletes their old snapshots and files, and only then removes the registry rows. While a database is `purging`, nothing syncs or installs it (`serve`, `auto_install`, the push SDK, `install`, `migrate`), so it cannot come back half purged. Interrupted or failed at any step (for example with the Iceberg catalog unreachable), it exits non-zero and completes when run again with the same arguments; `/v1/status` lists the databases still `purging`. Afterwards the same database name connecting again is a new database.

**`herdlake migrate --source S (--db D ... | --all-dbs) --sql FILE`** runs a migration file on polled databases (push sources: exit 2, use the SDK's `migrate()`). It needs the writer lock (exit 3 while `serve` runs). For each database (4 at a time), in one transaction on the database: drop the triggers, run the file; then reinstall the triggers and request a snapshot of every table, also when the migration failed. It prints one line per database and exits 1 if any failed. The file must not contain `BEGIN`, `COMMIT`, `END` or `ROLLBACK` (exit 2); `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` are allowed. Databases without capture are migrated without touching triggers.

**`herdlake publish [--source S [--table T]]`** publishes to the Iceberg catalog once, now, and prints per table `state skipped|published (N rows)|failed: ...` and the same for `changes`. Exit 2 without `[iceberg]` or with an unknown source or table; exit 1 when a table failed (a 409 means a concurrent pass won) or when a purge or retype holds the lake.

## Status page and metrics

Set `server.admin_token` (at least 16 bytes, different from the other tokens) to turn them on; without it `/status`, `/v1/status`, `/v1/dbs` and `/metrics` answer 404 and `serve` logs `status disabled: no server.admin_token`. Authenticate with `Authorization: Bearer <admin_token>` or HTTP Basic with the admin token as password and any user name (so a browser shows a login box). `/healthz` needs no token.

- `GET /status`: HTML rendered on the server, no JavaScript, refreshes every 10 s. Hints (such as "use push" or "give this push source credentials") are shown at the top.
- `GET /v1/status`: JSON with `generated_at`, `starting` (true while `serve` already answers queries but does not sync yet), `sources`, `buffer`, `commits`, `queries`, `publish`, `memory` and `problems`.
  - `sources[]`: `name`, `kind`, `mode`, `dbs` (count per status: `pending`, `snapshotting`, `live`, `error`, `not_installed`, `deleted`, `purging`), `dbs_total` (null until the source has listed its databases since the start, and again after its scheduling loop restarted), `poll_period_s` (the period the source can keep), `paused` (polling waits for the buffer), `push`, `fallback`, `dormant` (push databases waiting for their SDK), `last_contact_at`, `last_change_at`, `polls`, `changes`, `change_bytes` (approximate bytes of the changes read since the start), `errors`, `restarts` (the source's scheduling loop panicked and was restarted after 5 s, doubling up to 5 minutes), `api_calls` and `api_calls_per_5min` (D1), `discover_error`, `registry_error`, `hints`.
  - `buffer`: `bytes`, `max_bytes`, `oldest_s` (how long the oldest change not yet in the lake has waited). `commits`: `window_s` (300), `count`, `p50_ms`, `p95_ms`, `p99_ms`, `max_ms` of the commits that wrote changes. `queries`: `enabled`, `running`, `ok`, `rejected`, `failed`, `timeout`, `busy`, `cancelled`, `seconds_sum`. `publish`: `enabled`, `last_pass_started`, `last_pass_finished`, `last_pass_failed` (tables that failed in the last pass; 1 when the pass failed or was skipped as a whole), `last_pass_error` (the first failure as `source.table: reason`, without credentials, or null), `errors_total`, `tables[]` with `source`, `table`, `last_success`, `last_error`.
  - `memory`: DuckDB memory of the instances `serve` keeps open. `total_bytes` (the sum over the instances), `limits_total_bytes` (the sum of the `memory_limit` of every instance `serve` opens: the query engine's when queries are on, the Iceberg publisher's when `[iceberg]` is configured; null when a limit is not a size), and `instances` keyed `commit`, `fold`, `maintenance`, `snapshots` (the ingest's, sampled every 10 s; `maintenance` once its first round ran), `query` (read with the report, left out while its connection is busy) and `publish` (only while an Iceberg pass runs). Each has `total_bytes`, `limit_bytes`, `tags` (bytes by `duckdb_memory()` tag, empty tags left out), `age_s` (how old the sample is) and, for the four ingest instances, `cache_trims` (trims since the start).
  - `problems`: `not_installed`, `errors`, `deleted`, `schema_pending` (tables waiting for a schema decision) and `mismatches` (per table, rows with a non-NULL `_hl_mismatch`, first counted `maintenance_interval_s` after the start, then every 5 minutes, on the maintenance thread with a scan of each state table, so on a very large lake that count delays maintenance). Each has `total` and at most 100 `items`, so the page stays small with tens of thousands of databases; a list that could not be read has an `error`. Database, table names and errors are escaped in the HTML.
- `GET /v1/dbs`: the databases a page at a time, as `total` (all that match), `offset`, `limit` and `items[]` with `source`, `db`, `tenant`, `status`, `installed`, `error`, `error_count`, `warning`, `last_poll_at`, `last_change_at`, `deleted_at`. Parameters: `status` (a status, or `problem` for databases that fail, have a warning or are not installed), `q` (part of the database or tenant name), `offset`, `limit` (default 50, at most 500). 503 when the registry cannot be read.
- `POST /v1/admin/publish` (admin token as a bearer token or Basic password): starts a publish pass now instead of at the next `iceberg.interval_s`, and answers 202 `{"started": true}`, or `{"started": false}` when a pass is already running. The next pass is due an interval after this one ends. 404 without `[iceberg]`, 503 `{"error": "publishing is starting"}` until `serve` has started the publisher. The result shows in `/v1/status` `publish`.
- `GET /metrics`: Prometheus text format.

| Metric | Type | Meaning |
|---|---|---|
| `herdlake_dbs{source,status}` | gauge | Databases by source and status |
| `herdlake_buffer_bytes`, `herdlake_buffer_max_bytes` | gauge | Bytes in the buffer (including the batch being committed) and its limit |
| `herdlake_buffer_oldest_seconds` | gauge | Wait of the oldest change not in the lake yet; 0 when none |
| `herdlake_commit_seconds{quantile="0.5"\|"0.95"}`, `_sum`, `_count` | summary | Commits of the last 5 minutes that wrote changes |
| `herdlake_changes_total{source}` | counter | Changes read |
| `herdlake_change_bytes_total{source}` | counter | Approximate bytes of the changes read |
| `herdlake_source_errors_total{source}` | counter | Failed database turns |
| `herdlake_source_restarts_total{source}` | counter | Restarts of the source's scheduling loop after a panic |
| `herdlake_poll_period_seconds{source}` | gauge | The poll period the source can keep (`+Inf` when it cannot poll) |
| `herdlake_mismatch_rows{source,table}` | gauge | Rows with a value that did not fit its column, counted every 5 minutes |
| `herdlake_queries_running` | gauge | Queries running now |
| `herdlake_queries_total{outcome="ok"\|"rejected"\|"failed"\|"timeout"\|"busy"\|"cancelled"}` | counter | Queries that ended, by outcome |
| `herdlake_query_seconds_sum` | counter | Total time of the queries that ended |
| `herdlake_publish_last_success_timestamp_seconds{source,table}` | gauge | Last successful Iceberg publish of a table, Unix time |
| `herdlake_publish_errors_total` | counter | Failed table publishes and failed passes |
| `herdlake_duckdb_memory_bytes{instance,tag}` | gauge | DuckDB memory of each instance by `duckdb_memory()` tag |
| `herdlake_duckdb_memory_limit_bytes{instance}` | gauge | The `memory_limit` of each instance |
| `herdlake_duckdb_memory_sample_age_seconds{instance}` | gauge | How old each instance's memory sample is |
| `herdlake_duckdb_cache_trims_total{instance}` | counter | Cache trims of each ingest instance |

Status output and metrics carry names and numbers only, never tokens, connection strings or row values. The status reads the registry over its own connection with a 3 s limit per read, so a hung PostgreSQL never hangs the page; that connection sends a `statement_timeout` startup option, which some connection poolers reject.

## Configuration reference

The configuration is one TOML file. Any string may reference an environment variable as `${NAME}`; a missing variable is an error that names the variable, and errors never print substituted values. Unknown fields are refused. The **Default** column is the value used when the field is left out; "required" fields have none.

### Sizing memory

A `serve` process holds several DuckDB instances, each with its own `memory_limit`: four ingest instances (commit, fold, maintenance, snapshots) with `lake.memory_limit` each, the query engine with `query.memory_limit`, and during an Iceberg pass the publisher with half of `lake.memory_limit`. Each instance fills its limit over time with DuckLake's cache of per-snapshot table statistics, which DuckDB evicts only at the limit. So plan for the sum of the limits: 4 x `lake.memory_limit` + `query.memory_limit` + `lake.memory_limit` / 2, which is about 6.5 GB at the defaults (4 x 1 GB + 2 GB + 0.5 GB), plus about 0.5 to 1 GB outside DuckDB. The number of databases does not change it.

The periodic cache trim (`maintenance.cache_trim_interval_s`, default 300 s; 0 turns it off; otherwise 60 to 86400) lowers each ingest instance's limit for a moment so DuckDB drops those caches, which keeps the four ingest instances small (18 to 305 MiB each in the one-hour benchmark). The query engine is not trimmed (its configuration is locked): it grows to `query.memory_limit` (2 GB by default) and holds there. In the one-hour benchmark with the defaults and trimming on, the process peaked at 4290 MiB. With trimming off, plan for more than the sum: the caches then take more memory than DuckDB accounts for (about 1.36 times), and the investigation estimates 8.5 to 10 GB at the default limits (an estimate, not measured). On a small host, lower the limits before turning trims off: with `lake.memory_limit = "256MB"` and `query.memory_limit = "512MB"` a 1000-database run leveled off at about 1.9 GB. `/v1/status` `memory` and the `herdlake_duckdb_memory_*` metrics show each instance against its limit.

### Top level

| Field | Default | Notes |
|---|---|---|
| `workspace_id` | `"default"` | Must be `"default"` in this build; leave it out. |

### `[lake]`

| Field | Default | Notes |
|---|---|---|
| `catalog` | required | DuckLake catalog in PostgreSQL, for example `"postgres:host=db port=5432 dbname=herdlake user=herdlake password='${PG_PASSWORD}'"`. Use the libpq key=value form: a single-host `postgres://` URI is redacted too, but a URI with several hosts or an IPv6 literal is not. Herdlake's registry lives in the same database. PostgreSQL 18 or later recommended (see Limitations). TLS follows libpq for every connection Herdlake opens: `sslmode` is `disable`, `prefer` (the default: TLS when the server offers it, certificate unchecked), `require` (TLS, certificate unchecked unless `sslrootcert` is set), `verify-ca` or `verify-full` (certificate checked against `sslrootcert`, a PEM file, or `system` for the operating system's roots; without it `~/.postgresql/root.crt`). Use `verify-full` for a catalog reached over the internet. |
| `data_path` | required | Where the Parquet files go: a local directory or `s3://bucket/prefix/`. |
| `memory_limit` | `"1GB"` | Per DuckDB instance of the ingest (four of them); see [Sizing memory](#sizing-memory). |
| `inlining_row_limit` | twice `maintenance.flush_rows` | DuckLake data inlining limit, so the maintenance thread decides when to flush. |
| `catalog_max_connections` | unlimited | Most PostgreSQL connections one `serve` opens to the catalog, at least `query.threads` + 8 (12 with the defaults), 3 more with `[iceberg]` (4 with `catalog = "postgres"`). The writer lock, the ingest's DuckDB instances and the registry reads of the status page get one each (6), the Iceberg publisher 3 (its instance, which then runs one thread, and its rewrite lock; one more for the PostgreSQL Iceberg catalog, which is counted here because it usually connects as the same role), the query engine the rest; past that, work waits for a free connection instead of opening another. Fewer queries then run at once: the rest, less one for the view refresh, divided by `query.threads` + 1, at least 1, and at most `query.max_concurrency`; more are refused as busy. Set it when many lakes share one PostgreSQL server. |

### `[lake.s3]` and `[iceberg.s3]`

S3 credentials for an `s3://` data path (`[lake.s3]`, DuckDB's own credential chain without it) and for the Iceberg data files (`[iceberg.s3]`, `[lake.s3]` without it). Works with S3, R2, MinIO and SeaweedFS. GCS through its S3-compatible API (HMAC key, `endpoint = "storage.googleapis.com"`) should work but is untested.

| Field | Default | Notes |
|---|---|---|
| `key_id` | required | |
| `secret` | required | |
| `session_token` | none | Session token of temporary credentials, such as R2 temporary credentials. Leave it out for static keys. |
| `endpoint` | none | `host:port` of an S3-compatible store; AWS without it. |
| `region` | `"us-east-1"` | |
| `url_style` | `"vhost"` | `"vhost"` or `"path"`. |
| `use_ssl` | `true` | |

### `[ingest]`

| Field | Default | Notes |
|---|---|---|
| `commit_interval_ms` | `1000` | How often buffered changes are committed. |
| `fold_interval_ms` | `5000` | How often sealed segments are folded into the change logs and state tables. Does not change query visibility. |
| `offsets_compact_interval_s` | `60` | How often the per-commit position log is merged into one row per database. |
| `buffer_max_bytes` | `268435456` | Buffer limit (256 MiB), including the batch being committed. When full, pushes get 429 and polling pauses. |
| `per_db_batch_max` | `5000` | Most changes of one database per commit, so a big tenant does not hold up the others. |
| `snapshot_page_rows` | `500` | Rows per snapshot page. |

### `[maintenance]`

| Field | Default | Notes |
|---|---|---|
| `flush_rows` | `50000` | Inlined rows of a table after which they are flushed to Parquet. |
| `rewrite_delete_ratio` | `0.1` | Files with at least this share of deleted rows are rewritten. |
| `max_files_per_bucket` | `8` | A table up to `partition_rows` rows is rewritten whole when a partition has more files; a larger one at 4 times as many (one such table per round, never above 20 million rows). |
| `partition_rows` | `1000000` | See `max_files_per_bucket`. |
| `buckets` | `16` | Tenant hash buckets of the lake tables; at least 1. |
| `maintenance_interval_s` | `10` | Seconds between maintenance rounds. |
| `snapshot_retention_s` | `3600` | Lake snapshots older than this expire, so time travel reaches back about this far. Longer keeps deleted inlined rows in PostgreSQL longer, which slows reads and writes. |
| `changes_retention_days` | none | Days the change logs keep rows (at least 1); kept for ever without it. Deleted once an hour. |
| `cache_trim_interval_s` | `300` | 0 (off) or 60 to 86400. See [Sizing memory](#sizing-memory). |
| `stop_round_after_s` | `3600` | A stop runs one maintenance round, after the last commits and folds, when the last complete round is at least this many seconds old or there was none, so a serve that only runs for short spells still gets its files flushed and merged. 0 turns it off. |
| `stop_round_budget_s` | `30` | 1 to 600. The longest that stop round may take; what is left waits for the next round. |

### `[server]`

| Field | Default | Notes |
|---|---|---|
| `listen` | `"127.0.0.1:8080"` | HTTP: `/v1/ingest`, `/v1/query`, `/healthz`, `/status`, `/v1/status`, `/v1/dbs`, `/metrics`. Always opened. |
| `push_token` | none | Required (at least 16 bytes) when any source uses `mode = "push"`; shared by all push sources. |
| `query_token` | none | At least 16 bytes, different from `push_token`. Without it queries are off. |
| `admin_token` | none | At least 16 bytes, different from the other two. Without it the status routes answer 404. |
| `pg_listen` | `"127.0.0.1:5433"` | Postgres protocol, only with `query_token`. A non-loopback address logs a warning: there is no TLS. |
| `max_body_bytes` | `33554432` | Largest request body (32 MiB). |
| `hold_ms` | `2000` | How long a push request waits for a job; 1 to 5000. |
| `job_timeout_s` | `30` | How long a job handed to an SDK may stay unanswered; 1 to 35. |
| `pause_ttl_s` | `600` | Longest pause an SDK `migrate()` may hold a database; at least 1. |

### `[query]`

| Field | Default | Notes |
|---|---|---|
| `threads` | `4` | Threads of the query engine; at least 1. |
| `memory_limit` | `"2GB"` | Memory of the query engine. It does not spill: a sort or join over the limit fails. |
| `timeout_s` | `30` | 1 to 3600. |
| `max_concurrency` | `8` | Queries at once over HTTP and the Postgres protocol together; more are refused, not queued. |
| `max_rows` | `100000` | See [Querying](#querying). |
| `max_sql_bytes` | `1048576` | Largest SQL text. |

### `[iceberg]`

| Field | Default | Notes |
|---|---|---|
| `catalog` | `"rest"` | `rest` (an Iceberg REST catalog) or `postgres` (the Iceberg JDBC catalog tables in a PostgreSQL database, see [PostgreSQL catalog](#postgresql-catalog)). |
| `uri` | required | Iceberg REST catalog address. Only with `rest`. |
| `warehouse` | required | Only with `rest`. |
| `token` | none | Sent as a Bearer token. Only with `rest`. |
| `auth` | `"bearer"` | `bearer` or `sigv4` (AWS Signature Version 4, signed with the keys of `[iceberg.s3]`, which is then required; `token` must not be set). Only with `rest`. |
| `signing_name` | none | Required with `sigv4`: the service name, such as `glue` or `s3tables`. |
| `signing_region` | none | Required with `sigv4`. |
| `connection` | none | Required with `postgres`: the PostgreSQL connection string (URI or `key=value`, `sslmode` as for `lake.catalog`). Never shown in errors or logs. |
| `catalog_name` | none | Required with `postgres`: the `catalog_name` of every row Herdlake writes and reads. |
| `location` | none | `s3://bucket/prefix/`, ending in a slash. Namespaces Herdlake creates get it as their `location` property and tables it creates go to `<location><namespace>/<table>`; existing namespaces and tables stay where they are. Required with `postgres`. |
| `cleanup` | `true` | `false`: publishing expires no snapshot and deletes and lists no file; the catalog's own maintenance does that. |
| `namespace_prefix` | `""` | Put before the source name to make the namespace. |
| `interval_s` | `300` | Seconds between passes; 60 to 86400. |
| `snapshot_retention_s` | `86400` | Iceberg snapshots older than this expire; at least `interval_s`. |

Without `[iceberg.s3]` and `[lake.s3]` the configuration is refused (`iceberg needs s3 credentials`).

### `[[source]]`

| Field | Default | Notes |
|---|---|---|
| `name` | required | The query schema. Unique (case-insensitive); not starting with `_`, not `herdlake`, `lake`, `system`, `temp`, `main`, `memory`, `information_schema` or `pg_catalog`, without `.`, `:` or `/`. |
| `kind` | required | `"d1"`, `"do"`, `"libsql"` or `"sqlite"`. |
| `mode` | `"poll"` | `"poll"` or `"push"`; `"do"` needs `"push"`. |
| `auto_install` | `false` | Poll sources: `serve` installs capture on newly discovered databases. |
| `api_share` | `0.8` | D1: share of the account's API limit to use; above 0, at most 1. |
| `min_interval_ms` | `1000` | Poll interval after a read that found changes. |
| `max_interval_s` | `300` | Longest poll interval of an idle database; also the fallback poll interval of push sources. |
| `tenant` | `"name"` | `"name"` (the database name) or `{ map = "schema.table" }`, a PostgreSQL table `(db TEXT, tenant TEXT)` in the catalog database. |
| `columns` | `{}` | Lake type per column, `{ "table.column" = "BIGINT" }` (`BIGINT`, `DOUBLE`, `VARCHAR`, `BLOB`). |
| `account_id` | none | D1. Required for polling; for push, gives the fallback together with `api_token`. |
| `api_token` | none | D1, with `account_id`. |
| `match` | none | D1 and sqlite: glob over database names. Required for polling; a pushing sqlite source with `path` takes `"*"`. |
| `databases` | `[]` | libsql: `[{ name, url, token }]` (`token` optional; a `libsql://` url is reached over HTTPS). Required for polling; for push, the fallback. |
| `path` | none | sqlite: directory with one file per database. |
| `discover_interval_s` | `60` | Seconds between two discoveries of the source's databases. |
| `schema_check_interval_s` | `3600` | D1: seconds between full schema reads of a database. |
| `concurrency` | `32` | Databases of the source worked on at once; at least 1. |

## Security

- **Three tokens.** `push_token` (SDKs pushing changes), `query_token` (queries over HTTP, the Postgres protocol password) and `admin_token` (status page and metrics) must all differ and be at least 16 bytes. They are compared without an early exit on their content (the length is not hidden) and never appear in logs, errors or responses. Keep them in environment variables or secrets, not in the file.
- **The push token is shared by every push source.** Whoever holds it can push results for any database of any push source and so forge the lake's data for it; the server's jobs also run SQL through the SDK on your database. A leaked Worker secret exposes all push sources. Keep it in a Worker secret (`wrangler secret put HERDLAKE_TOKEN`), never in `vars`, code or a browser. The SDK refuses plain `http` URLs (except loopback).
- **The query token sees every tenant.** The open-source build has no per-tenant access control: do not give the query token, or a BI tool connected with it, to end customers. Query errors can quote values from the lake (the token holder can read them anyway); the server logs them at debug level only.
- **Do not start `serve` inside the lake's data directory.** With a query token, `serve` refuses to start when its working directory is inside a local `lake.data_path` (exit 1): DuckDB resolves relative file names against the working directory.
- **The Postgres protocol has no TLS.** It binds to loopback by default; for remote clients put it behind a TLS proxy (for example a TCP proxy that terminates TLS) and keep `pg_listen` on loopback. The same goes for HTTP: put `server.listen` behind HTTPS (the SDK requires `https`).
- **Catalog connection strings.** Use the libpq key=value form (`host=... password='...'`): its password is redacted from errors, as is a single-host `postgres://` URI, while a URI with several hosts or an IPv6 literal is not.
- **Query isolation.** User SQL is checked against an allowlist (only `SELECT` over the source views and the catalog views, no file, network or settings functions) and runs in a DuckDB instance that mounts the lake read-only, cannot reach other files or the network and has its settings locked.
- **Error messages** never contain customer values except literals of the user's own SQL; `verify` prints keys, never values.
- **`purge`** removes the data from the lake's Parquet files, the inlined rows in PostgreSQL, the catalog statistics, old snapshots and the Iceberg tables. Time travel of the whole lake starts over afterwards. PostgreSQL itself may keep copies outside the tables: purge vacuums the inlined data tables it touched, but freed space in heap pages is overwritten only as it is reused, and the write-ahead log, replicas and backups keep what they recorded until they roll over. Plan the retention of those for erasure requests.
- **DuckDB extensions.** The signature of every extension file is checked once per process, before it is first loaded. Later internal connections load the same files without repeating the check, as long as the files have not changed since (checking is most of the CPU of a start). The connection that runs your SQL always checks signatures. Anyone who can swap these files while herdlake runs could also replace the herdlake binary, so keep both writable only by the user who installs them.

## Benchmarks

All numbers are from one shared development machine (other projects ran at the same time; the load during each run is given):

- Apple M5 Pro, 18 cores, 68.7 GB memory, macOS 27.3, local APFS disk.
- PostgreSQL 19.0 (Homebrew, local), one new database per run.
- Object store and Iceberg catalog from `validation/compose.yml`: SeaweedFS, `libsql-server` and the Apache Iceberg REST fixture, in Docker Desktop (18 CPUs, 7.7 GB).
- Rust 1.97.1, DuckDB 2.0.1, all Herdlake settings at their defaults unless stated.

**Push latency** (`cargo test --release -p herdlake --test push_sdk push_latency_on_workerd -- --ignored`, the real SDK in local workerd: 20 Durable Objects and 2 D1 databases, 5 writes per second, 3 minutes, load 5 to 11), from the write's return to visibility in a query:

| p50 | p95 | p99 | max | HTTP requests per write |
|---|---|---|---|---|
| 546 ms | 1002 ms | 1057 ms | 1071 ms | 1.99 |

Nearly all of it is the wait for the next commit (`commit_interval_ms` = 1000).

**Poll latency** (`scripts/bench.sh --dbs N --seconds S`: local SQLite files, 10 tables of 100 rows per database, 2 changes per database per second in one transaction, lake on the local disk), from the source commit to visibility in a query (probed every 100 ms):

| Databases | Changes/s | Duration | Visible p50 | p95 | p99 | max | Commit p50 / p95 / p99 | First snapshot | Load |
|---|---|---|---|---|---|---|---|---|---|
| 100 | 200 | 300 s | 1085 ms | 1761 ms | 1971 ms | 2614 ms | 43 / 52 / 58 ms | 84 s | 6 to 9 |
| 1000 | 2000 | 600 s | 1161 ms | 1850 ms | 2025 ms | 2201 ms | 96 / 129 / 166 ms | 1573 s | 7 to 14 |

Both runs ended with the lake equal to the sources row by row (103,623 and 1,085,660 rows). The 1000-database run kept 1000 transactions per second with 0 errors and an average poll period of 1.01 s; per minute, commit p99 stayed between 120 and 213 ms without slowing down over time.

**One hour at 1000 databases with queries and Iceberg** (`scripts/bench.sh --dbs 1000 --seconds 3600 --query-clients 4 --s3 seaweed --sample-memory-s 30 --publish`: the real `herdlake serve` binary, lake files on SeaweedFS, 2000 changes per second, 4 query clients, Iceberg every 60 s; load 5 to 26, median 16):

| Measure | Result |
|---|---|
| Writes | 1000 transactions/s, 0 errors |
| Queries | 70,823, 0 errors, p50 / p95 / p99 167 / 450 / 570 ms |
| Commit p99 per 5-minute window | 143 to 461 ms in 10 of 12 windows; 609 and 747 ms in the 2 windows at load 18 to 26 (over the 500 ms target) |
| Lake vs sources at the end | 1,461,472 rows equal, 11.3 s after the writers stopped |
| Iceberg vs lake at the end | 20 tables, 8,384,464 rows, 0 differences, 0 delete files |
| Process memory (`phys_footprint`) | peak 4290 MiB, against a 6199 MiB sum of the DuckDB limits |
| First snapshot of 1000 databases | 1266 s |

To reproduce, start the services in `validation/compose.yml` (for `--s3 seaweed` and `--publish`), have PostgreSQL at `HERDLAKE_TEST_PG` (default `postgresql://postgres:postgres@127.0.0.1:34321`) and `uv` for the PyIceberg comparison, then run the commands above from the repository. `bench.sh` prints the machine configuration, builds the release binaries and passes its arguments to `p2_scale`, which writes a JSON result with `--out FILE`. Other options: `--memory-limit`, `--query-memory-limit`, `--fold-interval-ms`, `--rows-per-db`, `--writers`.

## Limitations

**Capture and sources**

- `-0.0` becomes `0.0`: SQLite's SQL layer cannot tell them apart.
- Tables whose primary key allows NULL: rows whose keys contain NULL and are otherwise equal become one row in the lake. `install` warns about such tables.
- Tables without a primary key are keyed by rowid, which `VACUUM` can change.
- Rows logged by key only (rows over 900 KB, rows a `REPLACE` removed through another unique index) are read back at poll time: the change log may miss intermediate versions of such rows, and of rows whose change was recorded under the old schema and updated again in the same read. The current state is right. Unique indexes the triggers cannot cover (such as expression indexes) are warned about at install; repair with `verify --repair`.
- After adding a column, a snapshot page read in the short window before the triggers are reinstalled can keep the column's default value for some rows.
- The capture backlog limit (100,000 rows or 512 MiB per database) is fixed. Past it, capture stops and the database is snapshotted again once Herdlake catches up.
- Initial snapshots are slow: about 0.5 to 0.8 databases of 1000 rows per second locally (1000 such databases took 21 to 33 minutes).
- An idle database's first new write can take up to `max_interval_s` (300 s) to be read.
- D1: `meta.changes` includes trigger rows; integers above 2^53 lose precision through the HTTP API; schema changes that keep the object count and SQL length of `sqlite_schema` are found within `schema_check_interval_s`; rows read back by key are not split by response size.
- Turso and libSQL: databases must be listed in the configuration (no discovery by name; that needs a Turso Platform API token).
- `kind = "sqlite"` is for development and tests.
- Push sources: `install` and `uninstall` without `--source` are refused when any source is a push source; name the source in mixed configurations. All push sources share one token.
- SDK: `mayWrite` detection misses `WITH ... INSERT` through `first()` / `raw()` (D1) and multi-statement strings starting with `SELECT` (Durable Objects); call `notify()` after such writes.

**Lake and ingest**

- One writer per lake: `serve` is a single process, no high availability.
- Time travel reaches back about `snapshot_retention_s` (1 hour). `purge` resets time travel for the whole lake: all lake snapshots are expired.
- A lost writer lock with a database overflowing at the same moment has a very narrow window in which a backlog reset on the source is not noticed by the new process; that database is then right again after its next snapshot.
- The maintenance thread turns off PostgreSQL statistics on one column of DuckLake's inlined data tables; clearing statistics already collected needs PostgreSQL 18 or later. On older versions folds of hot tables can stay slow.
- Lake changes retention (`changes_retention_days`) does not bump the `rewrites` counter, so it does not make the Iceberg current state republish; the Iceberg change table applies its own retention.
- Commit latency: in the one-hour benchmark, commit p99 went over 500 ms (609 and 747 ms) in 2 of 12 five-minute windows while the shared machine's load was 18 to 26; an earlier run at load 10 to 20 without cache trims stayed under 465 ms. Whether part of it is the cost of a cache trim (the next commit reads the statistics again) is not yet separated from the machine load; `cache_trim_interval_s = 0` turns trims off, but then plan for more memory: an estimated 8.5 to 10 GB at the default limits instead of the 4290 MiB peak measured with trims on (see [Sizing memory](#sizing-memory)).

**Memory**

- The process needs roughly the sum of the DuckDB memory limits (about 6.5 GB at the defaults; see [Sizing memory](#sizing-memory)). The cache trim keeps the ingest instances small; the query engine is not trimmed and fills its limit (2 GB by default).
- Open item: in the one-hour run on macOS, the memory outside DuckDB grew slowly (+612 ± 256 MiB/h over the last 30 minutes, R² 0.09, noisy). It is not proven to be a leak: the number includes the Iceberg publisher's memory and sampling lag, and without trims that part was flat; allocator retention after trims is the main hypothesis. Not yet measured on Linux. Watch `/v1/status` `memory` and the `herdlake_duckdb_memory_*` metrics.
- The query engine leveling off at its limit was inferred from a lower-limit run, not observed within the hour at 2 GB.

**Commands**

- `verify` keeps (key bytes + 8) bytes per row of one (database, table) in memory. Lake files hold many databases, so verifying each database reads most of the table: on a large table with many databases, the lake reading cost is about the number of databases times a full table scan. `verify` on a lake that `serve` never created fails with exit 1.
- `retype`: the lake does not record the original SQLite type of values that fit their column, so integral DOUBLE values and canonical integer text are ambiguous; retype keeps its best guess, prints how many values were ambiguous and, when any were, to run `herdlake verify --repair` with `serve` running to reconcile them with the source.
- `purge` erases the purged values from the lake, its storage and the catalog's tables and statistics, but not from PostgreSQL's write-ahead log, replicas or backups. Its DuckDB internals (scheduling files for deletion, clearing DuckLake's column statistics) were checked on the pinned DuckLake version: rerun the `purge` tests after upgrading.
- `purge` and `retype` wait up to 60 s for a running publish pass; a standalone `herdlake publish` pass longer than that makes them exit 3.
- `migrate`: each database's migration runs in one transaction, so the file must not contain `BEGIN` or `COMMIT`; `PRAGMA foreign_keys` has no effect and `VACUUM` fails inside it; D1 table rebuilds need `PRAGMA defer_foreign_keys = true` instead; writers of local SQLite files wait for the migration; after an interruption, run `migrate` again (it reinstalls the triggers and requests snapshots also where the migration fails, for example because a database was already migrated).

**Queries**

- `information_schema` and `pg_catalog` views list every source table twice and show internal tables and schemas (`_herdlake`, `_hl_<source>`, `_hl_pending`, `main`). These are names only: querying them is refused. Metabase's paths are rewritten clean; other tools that read `information_schema` directly see the duplicates.
- Every query copies the whole buffer when it has changed since the last query (incremental copy is not implemented): with 100,000 buffered rows that change all the time, about 150 ms instead of 26 ms.
- Query execution errors can quote values from the lake and are returned as they are to the client holding the query token; they are logged at debug level only.
- Postgres protocol: no TLS; `SET search_path` is ignored; transactions are not real (after an error the next statement runs); the extended protocol describes a statement by running it with `LIMIT 0`; parameters without a cast are reported as text; no idle timeout after authentication; psql `\l` and `\d+` fail; `_hl_committed_at` is a timestamp without time zone (UTC). Only the API paths of Metabase and Grafana were tested, not every screen (Grafana's visual query builder and Metabase's X-rays are untested).
- The query engine does not spill to disk: queries over `query.memory_limit` fail.

**Iceberg**

- The two Iceberg tables of one source table are committed separately, not atomically together.
- Change tables published before the late `reset` row fix may lack `reset` rows; a full rewrite recovers them. A late `reset` row is appended after rows with higher batches.
- Correctness of the change table watermark depends on DuckLake row-id behavior verified on the pinned versions: rerun the `iceberg` and `crash` tests after upgrading DuckDB or DuckLake.
- Not tested with the R2 Data Catalog.
- Each pass adds one small data file per change table that has new rows, and these are never compacted: at the default interval (288 passes a day) a busy table gathers about 100,000 files a year. Manifests are merged, but readers still open many small files, and every pass lists the whole table location to find orphans, so that listing (S3 LIST requests) and the pass time grow with the file count. Rewrite old change tables with an Iceberg engine (for example Spark's `rewrite_data_files`) when this matters.
- A full-state copy longer than `maintenance.snapshot_retention_s` can fail repeatedly (see Resources in [Iceberg](#iceberg)).
- A `purge` that failed at its Iceberg step leaves the purged rows in the Iceberg tables until it is run again; the databases stay `purging` meanwhile.

**Storage and platform tests**

- Local directories and S3-compatible storage (S3, R2, MinIO, SeaweedFS) are supported; GCS only through its S3-compatible API, untested.
- The one-hour load test ran on SeaweedFS on the same machine; a one-hour run on R2 was not done. Kill -9 recovery was tested locally only, not against the real D1 and Durable Objects.
- Some tests depend on local services and print `skipped: <reason>` (counted as passed by cargo) when the libSQL container or the SDK's `node_modules` are missing. Set `HERDLAKE_REQUIRE_LOCAL_SERVICES=1` to make the acceptance tests fail instead of skipping. Time-sensitive tests can fail on a heavily loaded machine, for example `query_http::stopping_cancels_running_queries`, the publish crash tests, `cli::serve_syncs_sqlite_and_libsql_sources_until_they_match`, `acceptance::a_snapshot_after_a_publish_pass_reaches_the_iceberg_change_log` and the validation test `merge::no_loss_or_duplicates_while_committing` (which passed only once the load was under about 10).

**Docker**

- The image build needs about 3.7 GB of free memory in the Docker VM at the default 2 jobs and took about 19 to 41 minutes from scratch on the benchmark machine, depending on its load; the image is 473 MB.
- The PostgreSQL password of the compose setup must not contain `'` or `\`.
- The health check assumes `server.listen` on port `HERDLAKE_HEALTH_PORT` (8080) inside the container.

## Releasing

`.github/workflows/release.yml` builds the Docker image natively for linux/amd64 and linux/arm64, runs the quick start against each (`scripts/smoke-image.sh IMAGE`, which also works locally), then pushes one multi-platform image to `ghcr.io/<owner>/<repository>` and creates a GitHub release. To release, set the version in `crates/herdlake/Cargo.toml` and push the matching tag, for example `v0.1.0`. Running the workflow by hand builds and tests without publishing.

## License

Herdlake is dual-licensed by component:

- **Apache-2.0** ([LICENSE-APACHE](LICENSE-APACHE)): `crates/herdlake-core` (change format, configuration, trigger generation), `crates/herdlake-sources` (D1, libSQL and SQLite clients) and the TypeScript SDK in `sdk/typescript`. You can embed these in your own code under the Apache terms. Each of these directories carries its own copy of the Apache license as `LICENSE`, so packages built from them include it.
- **AGPL-3.0-only** ([LICENSE](LICENSE)): `crates/herdlake-ingest`, `crates/herdlake-lake` (including the Iceberg publisher), `crates/herdlake-query`, `crates/herdlake-server`, the `herdlake` binary in `crates/herdlake`, and the Docker image built from `deploy/`. Everything else in this repository is under the AGPL-3.0 unless a crate says otherwise; `crates/herdlake-testkit` and `validation` are test code and not published.

Running an unmodified Herdlake for your own application does not require you to publish your application's code. If you modify the AGPL parts and let others use them over a network, the AGPL requires you to offer them your modified source.
