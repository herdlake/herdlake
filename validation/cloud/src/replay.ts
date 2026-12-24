import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import type { Target } from "./targets.ts";

const EMIT = new URL("../../../target/debug/examples/emit_sql", import.meta.url).pathname;

interface TableInfo {
  name: string;
  columns: { name: string }[];
  pk: string[];
}
interface Emitted {
  install: string[];
  uninstall: string[];
  tables: TableInfo[];
}

const QUERIES: Record<string, string> = JSON.parse(execFileSync(EMIT, ["queries"], { encoding: "utf8" }));
const COLUMNS: Record<string, string[]> = {
  objects: ["name", "kind", "without_rowid"],
  columns: ["table", "name", "declared_type", "not_null", "pk", "hidden"],
  indexes: ["table", "name", "origin", "partial"],
  index_columns: ["index", "column", "collation"],
};
const NUMERIC = new Set(["without_rowid", "not_null", "pk", "hidden", "partial"]);

export async function scalar(t: Target, sql: string): Promise<number> {
  return Number((await t.query(sql))[0][0]);
}

export async function emit(t: Target, maxRows?: number): Promise<Emitted> {
  const rows: Record<string, object[]> = {};
  for (const [name, sql] of Object.entries(QUERIES)) {
    rows[name] = (await t.query(sql)).map((r) =>
      Object.fromEntries(COLUMNS[name].map((c, i) => [c, NUMERIC.has(c) ? Number(r[i]) : r[i]])),
    );
  }
  const input = JSON.stringify({ rows, max_rows: maxRows });
  return JSON.parse(execFileSync(EMIT, { input, encoding: "utf8", maxBuffer: 1 << 28 }));
}

export async function install(t: Target, maxRows?: number): Promise<void> {
  await t.exec((await emit(t, maxRows)).install);
}

const quote = (s: string) => `"${s.replaceAll('"', '""')}"`;
const CLASSES: Record<string, string> = { i: "integer", r: "real", t: "text", x: "text", b: "blob" };

/** Same notation as the source query below: `class:literal`, bytes in hex. */
function normalize(cell: string | null): string {
  if (cell === null) return "null:";
  const body = cell.slice(2);
  const literal = cell[0] === "t" ? Buffer.from(body).toString("hex").toUpperCase() : body;
  return `${CLASSES[cell[0]]}:${literal}`;
}

const decode = (encoded: unknown) => (JSON.parse(String(encoded)) as (string | null)[]).map(normalize);

/** Replays the change table and compares with the table itself. */
export async function assertReplayMatches(t: Target, name: string): Promise<void> {
  const table = (await emit(t)).tables.find((x) => x.name === name);
  assert.ok(table, `${name} is captured`);
  const cells = table.columns.map(({ name: c }) => {
    const v = quote(c);
    return `typeof(${v}) || ':' || CASE typeof(${v}) WHEN 'null' THEN '' WHEN 'real' THEN printf('%!.17g', ${v}) WHEN 'integer' THEN CAST(${v} AS TEXT) ELSE hex(${v}) END`;
  });
  const keyAt = table.pk.map((k) => table.columns.findIndex((c) => c.name === k));
  const want = new Map<string, unknown[]>();
  for (const row of await t.query(`SELECT ${cells.join(", ")} FROM ${quote(name)}`)) {
    want.set(JSON.stringify(keyAt.map((i) => row[i])), [...row]);
  }
  const got = new Map<string, unknown[]>();
  const changes = await t.query(`SELECT op, pk, row FROM _herdlake_changes WHERE tbl = '${name.replaceAll("'", "''")}' ORDER BY seq`);
  for (const [op, pk, row] of changes) {
    const key = JSON.stringify(decode(pk));
    const value = op === "c" ? want.get(key) : op === "d" ? undefined : decode(row);
    if (value) got.set(key, value);
    else got.delete(key);
  }
  const sorted = (m: Map<string, unknown[]>) => [...m].sort(([a], [b]) => (a < b ? -1 : 1));
  assert.deepEqual(sorted(got), sorted(want));
}
