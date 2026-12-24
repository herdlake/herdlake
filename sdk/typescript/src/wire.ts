// Wire types of POST /v1/ingest. The Rust definition is
// crates/herdlake-sources/src/push.rs; field names must match it exactly.

export const PROTOCOL_VERSION = 1;

export type SourceKind = "d1" | "do" | "libsql" | "sqlite";
export type Control = "pause" | "resume" | "uninstall";
export type WireValue = number | string | null;

/** The rows of one statement: raw, as the source database returned them. */
export interface WireRows {
  columns: string[];
  rows: WireValue[][];
}

/** The result of one job: one entry per statement, or the error that rolled the job back. */
export interface JobResult {
  job: string;
  results?: WireRows[];
  error?: string;
}

export interface IngestRequest {
  v: number;
  source: string;
  db: string;
  tenant?: string;
  kind: SourceKind;
  wake?: boolean;
  result?: JobResult;
  op?: Control;
}

export type IngestReply =
  | { job: { id: string; statements: string[] } }
  | { idle: true }
  | { ok: true };

const KINDS: readonly string[] = ["d1", "do", "libsql", "sqlite"];
const OPS: readonly string[] = ["pause", "resume", "uninstall"];

const BLOB_ERROR = "unexpected blob in a Herdlake query result";

/** Converts a driver value to the wire encoding: null, a number or a string. Never echoes the value in an error. */
export function toWireValue(v: unknown): number | string | null {
  if (v === null || v === undefined) return null;
  switch (typeof v) {
    case "string":
      return v;
    case "number":
      if (!Number.isFinite(v)) throw new Error("herdlake: a non-finite number in a query result");
      return v;
    case "boolean":
      return v ? 1 : 0;
    case "bigint":
      if (v > BigInt(Number.MAX_SAFE_INTEGER) || v < -BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error("herdlake: an integer outside the safe range in a query result");
      }
      return Number(v);
  }
  if (v instanceof ArrayBuffer || ArrayBuffer.isView(v)) throw new Error(BLOB_ERROR);
  throw new Error("herdlake: an unsupported value type in a query result");
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function str(o: Record<string, unknown>, k: string): string {
  const v = o[k];
  if (typeof v !== "string") throw new Error(`herdlake: field ${k} must be a string`);
  return v;
}

function parseWireRows(v: unknown): WireRows {
  if (!isObject(v) || !Array.isArray(v.columns) || !Array.isArray(v.rows)) {
    throw new Error("herdlake: malformed rows");
  }
  const columns = v.columns.map((c) => {
    if (typeof c !== "string") throw new Error("herdlake: column names must be strings");
    return c;
  });
  const rows = v.rows.map((r) => {
    if (!Array.isArray(r)) throw new Error("herdlake: a row must be an array");
    return r.map((x) => {
      if (x !== null && typeof x !== "number" && typeof x !== "string") {
        throw new Error("herdlake: a value must be null, a number or a string");
      }
      return x as WireValue;
    });
  });
  return { columns, rows };
}

/** Validates a request body (used for the shared fixture and by tools that read requests). */
export function parseIngestRequest(v: unknown): IngestRequest {
  if (!isObject(v)) throw new Error("herdlake: a request must be an object");
  if (v.v !== PROTOCOL_VERSION) throw new Error("herdlake: unsupported protocol version");
  const kind = str(v, "kind");
  if (!KINDS.includes(kind)) throw new Error("herdlake: unknown kind");
  const out: IngestRequest = { v: PROTOCOL_VERSION, source: str(v, "source"), db: str(v, "db"), kind: kind as SourceKind };
  if (v.tenant !== undefined) out.tenant = str(v, "tenant");
  if (v.wake !== undefined) {
    if (typeof v.wake !== "boolean") throw new Error("herdlake: wake must be a boolean");
    out.wake = v.wake;
  }
  if (v.result !== undefined) {
    if (!isObject(v.result)) throw new Error("herdlake: result must be an object");
    const r: JobResult = { job: str(v.result, "job") };
    if (v.result.results !== undefined) {
      if (!Array.isArray(v.result.results)) throw new Error("herdlake: results must be an array");
      r.results = v.result.results.map(parseWireRows);
    }
    if (v.result.error !== undefined) r.error = str(v.result, "error");
    out.result = r;
  }
  if (v.op !== undefined) {
    const op = str(v, "op");
    if (!OPS.includes(op)) throw new Error("herdlake: unknown op");
    out.op = op as Control;
  }
  return out;
}

/** The JSON object of a request, with a fixed key order. */
export function buildRequest(r: IngestRequest): Record<string, unknown> {
  const o: Record<string, unknown> = { v: r.v, source: r.source, db: r.db };
  if (r.tenant !== undefined) o.tenant = r.tenant;
  o.kind = r.kind;
  if (r.wake !== undefined) o.wake = r.wake;
  if (r.result !== undefined) {
    const res: Record<string, unknown> = { job: r.result.job };
    if (r.result.results !== undefined) res.results = r.result.results;
    if (r.result.error !== undefined) res.error = r.result.error;
    o.result = res;
  }
  if (r.op !== undefined) o.op = r.op;
  return o;
}

/** Validates a reply body. */
export function parseReply(v: unknown): IngestReply {
  if (isObject(v)) {
    if (isObject(v.job)) {
      const id = str(v.job, "id");
      const st = v.job.statements;
      if (!Array.isArray(st) || st.some((s) => typeof s !== "string")) {
        throw new Error("herdlake: job statements must be strings");
      }
      return { job: { id, statements: st as string[] } };
    }
    if (v.idle === true) return { idle: true };
    if (v.ok === true) return { ok: true };
  }
  throw new Error("herdlake: unrecognized reply");
}
