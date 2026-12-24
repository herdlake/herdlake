// Prints how each platform reports writes with and without the triggers.
import { install, scalar } from "./replay.ts";
import { openTargets } from "./targets.ts";

const KEEP = ["changes", "last_row_id", "rows_read", "rows_written", "duration"];
const pick = (meta: Record<string, unknown>) => Object.fromEntries(KEEP.filter((k) => k in meta).map((k) => [k, meta[k]]));

for (const factory of openTargets(process.env.TARGET ?? "local")) {
  const t = await factory.start();
  try {
    await t.reset();
    let version = "not available";
    try {
      version = String((await t.query("SELECT sqlite_version()"))[0][0]);
    } catch {}
    console.log(`\n${factory.name}: SQLite ${version}`);
    await t.exec(["CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INT)"]);
    const writes = (id: number) => [
      `INSERT INTO users VALUES (${id}, 'u${id}', 1)`,
      `UPDATE users SET n = 2 WHERE id = ${id}`,
      `DELETE FROM users WHERE id = ${id}`,
    ];
    const plain = await t.exec(writes(42));
    await install(t);
    const captured = await t.exec(writes(43));
    ["insert", "update", "delete"].forEach((op, i) =>
      console.log(op, "plain", JSON.stringify(pick(plain[i])), "captured", JSON.stringify(pick(captured[i]))),
    );
    // One request both prunes what was acknowledged and reads what is next.
    await t.exec(["DELETE FROM _herdlake_changes WHERE seq < 2", "SELECT count(*) FROM _herdlake_changes"]);
    console.log("rows after prune", await scalar(t, "SELECT count(*) FROM _herdlake_changes"));
  } finally {
    await t.close();
  }
}
