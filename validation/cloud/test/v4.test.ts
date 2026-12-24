import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { assertReplayMatches, install, scalar } from "../src/replay.ts";
import { openTargets, type Target } from "../src/targets.ts";

const ops = async (t: Target) =>
  (await t.query("SELECT op FROM _herdlake_changes ORDER BY seq")).map((r) => r[0]);

for (const open of openTargets(process.env.TARGET ?? "local")) {
  describe(open.name, () => {
    let t: Target;
    before(async () => {
      t = await open.start();
    });
    after(() => t?.close());

    // Every test starts from an empty database.
    const fresh = async (ddl: string[], maxRows?: number) => {
      await t.reset();
      await t.exec(ddl);
      await install(t, maxRows);
    };

    test("insert_update_delete_replay", async () => {
      await fresh(["CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, n)"]);
      await t.exec(["INSERT INTO items VALUES (1,'a',1), (2,'b',2)", "UPDATE items SET n = 5 WHERE id = 1"]);
      await assertReplayMatches(t, "items");
      await t.exec(["DELETE FROM items WHERE id = 1"]);
      assert.deepEqual(await ops(t), ["i", "i", "u", "d"]);
      await assertReplayMatches(t, "items");
    });

    test("values_round_trip", async () => {
      await fresh(["CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, n)"]);
      const literals = [
        "-9223372036854775808", "9223372036854775807", "9007199254740993", "0.1", "5.0", "9e999", "-9e999",
        "1.7976931348623157e308", "'a' || char(0) || 'b'", "''", "char(10) || '\"' || char(92)",
        "char(129525) || char(27721)", "CAST(x'ff41' AS TEXT)", "x''", "x'00ff'", "NULL",
      ];
      await t.exec(literals.map((v) => `INSERT INTO items (n) VALUES (${v})`));
      assert.equal((await ops(t)).length, literals.length);
      await assertReplayMatches(t, "items");
    });

    test("hundred_column_table", async () => {
      const cols = Array.from({ length: 99 }, (_, i) => `a_rather_long_column_name_for_a_wide_table_${i} TEXT`);
      await fresh([`CREATE TABLE wide (id INTEGER PRIMARY KEY, ${cols.join(",")})`]);
      await t.exec([
        "INSERT INTO wide (id, a_rather_long_column_name_for_a_wide_table_98) VALUES (1, 'x')",
        "UPDATE wide SET a_rather_long_column_name_for_a_wide_table_0 = 'y'",
      ]);
      assert.deepEqual(await ops(t), ["i", "u"]);
      await assertReplayMatches(t, "wide");
    });

    test("replace_on_secondary_unique_key", async () => {
      await fresh(["CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INT)"]);
      await t.exec([
        "INSERT INTO users VALUES (1,'a',1), (2,'b',2), (3,'c',3)",
        "INSERT OR REPLACE INTO users VALUES (9,'a',9)",
        "UPDATE OR REPLACE users SET email = 'b' WHERE id = 3",
        "INSERT OR IGNORE INTO users VALUES (4,'b',4)",
      ]);
      assert.equal(await scalar(t, "SELECT count(*) FROM users"), 2);
      await assertReplayMatches(t, "users");
    });

    test("oversized_row", async () => {
      await fresh(["CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)"]);
      await t.exec(["INSERT INTO blobs VALUES (1, zeroblob(1500000))", "INSERT INTO blobs VALUES (2, zeroblob(890000))"]);
      assert.deepEqual(await ops(t), ["c", "i"]);
      assert.equal(await scalar(t, "SELECT sum(length(b)) FROM blobs"), 2390000);
    });

    test("overflow_stops_capture_but_not_writes", async () => {
      await fresh(["CREATE TABLE items (id INTEGER PRIMARY KEY, n)"], 512);
      await t.exec(Array.from({ length: 20 }, () =>
        "INSERT INTO items (n) WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 100) SELECT i FROM s"));
      assert.equal(await scalar(t, "SELECT count(*) FROM items"), 2000);
      assert.equal(await scalar(t, "SELECT v FROM _herdlake_meta WHERE k = 'overflow'"), 1);
      assert.ok((await scalar(t, "SELECT count(*) FROM _herdlake_changes")) <= 768);
    });

    test("failed_batch_leaves_no_change", async () => {
      await fresh(["CREATE TABLE items (id INTEGER PRIMARY KEY, n NOT NULL)"]);
      await assert.rejects(t.exec(["INSERT INTO items VALUES (1, 1)", "INSERT INTO items VALUES (2, NULL)"]));
      assert.equal(await scalar(t, "SELECT count(*) FROM items"), 0);
      assert.deepEqual(await ops(t), []);
    });
  });
}
