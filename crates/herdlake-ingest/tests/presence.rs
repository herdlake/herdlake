//! What the DuckLake catalog tells of a database's rows
//! ([`Registry::rows_of`]) against counting them.

use herdlake_core::config::LakeSection;
use herdlake_core::{Column, LakeType, Table};
use herdlake_ingest::{Committer, LakeSchema};
use herdlake_lake::{Catalog, DbRows, Registry, Role, TableLayout, open_lake};
use herdlake_testkit::TestDb;

struct Lake {
    pg: TestDb,
    _dir: tempfile::TempDir,
    conn: duckdb::Connection,
    layout: TableLayout,
    other: TableLayout,
}

const DBS: [&str; 5] = ["a", "b", "it's \\ é", "none", "aa"];

fn table(name: &str, columns: &[&str]) -> Table {
    Table {
        name: name.to_owned(),
        columns: columns
            .iter()
            .map(|c| Column {
                name: (*c).to_owned(),
                declared_type: "TEXT".to_owned(),
                default_sql: None,
            })
            .collect(),
        pk: vec!["id".to_owned()],
        rowid_pk: false,
        unique: Vec::new(),
        rowid_alias: None,
    }
}

impl Lake {
    fn new() -> Self {
        let pg = TestDb::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cfg = LakeSection {
            catalog: pg.url.clone(),
            data_path: format!("{}/", dir.path().display()),
            memory_limit: "1GB".to_owned(),
            inlining_row_limit: Some(10),
            catalog_max_connections: None,
            s3: None,
        };
        // Creates the internal tables.
        drop(Committer::open(open_lake(&cfg, Role::Commit).unwrap()).unwrap());
        let conn = open_lake(&cfg, Role::Commit).unwrap();
        let ty = |_: &str| LakeType::Varchar;
        let catalog = Catalog::new(&conn);
        let layout = catalog
            .ensure_table("s", &table("T\"1", &["id", "v", "Odd \"n'"]), &ty)
            .unwrap();
        let other = catalog
            .ensure_table("s", &table("empty", &["id"]), &ty)
            .unwrap();
        Self {
            pg,
            _dir: dir,
            conn,
            layout,
            other,
        }
    }

    fn run(&self, sql: &str) {
        let [seg0, seg1] = &self.layout.segments;
        let sql = sql
            .replace("{t}", &self.layout.lake)
            .replace("{seg0}", seg0)
            .replace("{seg1}", seg1);
        self.conn
            .execute_batch(&sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// `n` rows of `db` with `v` as given, in a file when `n` is over 10.
    fn insert(&self, to: &str, db: &str, from: u32, n: u32, v: &str) {
        self.run(&format!(
            "INSERT INTO {to} (_hl_db, id, v) SELECT '{}', i::VARCHAR, {v} FROM range({from}, {}) r(i)",
            db.replace('\'', "''"),
            from + n
        ));
    }

    /// Checks every certain answer against the count; returns the answers
    /// for table `T"1`, by database.
    fn check(&self, step: &str) -> Vec<Option<DbRows>> {
        let layout = Catalog::new(&self.conn)
            .layout("s", "T\"1")
            .unwrap()
            .unwrap();
        let layouts = [self.other.clone(), layout];
        let mut registry = Registry::connect(&self.pg.url, "default").unwrap();
        DBS.iter()
            .map(|db| {
                let rows = registry.rows_of(&layouts, db).unwrap();
                assert_eq!(rows[0], Some(DbRows::default()), "{step}, {db}: empty");
                let schema = |rows| LakeSchema::resolve(&self.conn, &layouts, rows, db).unwrap();
                assert_eq!(
                    format!("{:?}", schema(rows.clone())),
                    format!("{:?}", schema(vec![None, None])),
                    "{step}, {db}"
                );
                rows[1].clone()
            })
            .collect()
    }
}

fn rows(filled: &[&str]) -> Option<DbRows> {
    Some(DbRows {
        has_rows: true,
        filled: filled.iter().map(|c| (*c).to_owned()).collect(),
    })
}

#[test]
fn the_catalog_and_a_count_agree() {
    let l = Lake::new();
    let none = Some(DbRows::default());
    assert_eq!(l.check("new"), vec![none.clone(); 5]);

    l.insert("{t}", "a", 0, 3, "NULL");
    l.insert("{t}", DBS[2], 0, 1, "'x'");
    let got = l.check("inlined");
    assert_eq!(got[0], rows(&["id"]));
    assert_eq!(got[2], rows(&["id", "v"]));
    assert_eq!([&got[1], &got[3], &got[4]], [&none; 3]);

    // Files of one database each.
    l.insert("{t}", "a", 100, 50, "NULL");
    l.insert("{t}", "b", 100, 50, "CASE WHEN i < 105 THEN 'x' END");
    let got = l.check("files");
    assert_eq!(got[0], rows(&["id"]));
    assert_eq!(got[1], rows(&["id", "v"]));
    assert_eq!(got[3], none);

    // Fewer rows left than values: whether one is left is not certain.
    l.run("DELETE FROM {t} WHERE _hl_db = 'b' AND id::INT BETWEEN 100 AND 104");
    assert_eq!(l.check("inlined deletes")[1], None);
    l.run("DELETE FROM {t} WHERE _hl_db = 'b' AND id::INT BETWEEN 105 AND 130");
    assert_eq!(l.check("a delete file")[1], None);
    l.run("DELETE FROM {t} WHERE _hl_db = 'b'");
    l.check("all deleted");
    l.run("DELETE FROM {t} WHERE _hl_db = 'a' AND id::INT < 100");
    assert_eq!(l.check("inlined rows deleted")[0], rows(&["id"]));

    // Segments: a row without `_hl_row` is a deletion.
    l.insert("{seg0}", "b", 0, 2, "'x'");
    l.check("segment deletions");
    l.run("UPDATE {seg0} SET _hl_row = 'r' WHERE id = '1'");
    assert_eq!(l.check("segment rows")[1], rows(&["id", "v"]));
    l.insert("{seg1}", "aa", 0, 20, "'x'");
    l.check("a segment file");
    l.run("DELETE FROM {seg0}; DELETE FROM {seg1}");

    // One file of several databases.
    l.run(
        "INSERT INTO {t} (_hl_db, id, v) SELECT CASE WHEN i % 2 = 0 THEN 'a' ELSE 'b' END, \
         i::VARCHAR, CASE WHEN i % 2 = 0 THEN 'x' END FROM range(1000, 1050) r(i)",
    );
    let got = l.check("a shared file");
    assert_eq!(got[1], None);
    assert_eq!(got[3], none);
}

#[test]
fn a_changed_column_is_not_taken_for_another() {
    let l = Lake::new();
    l.insert("{t}", "a", 0, 3, "'1'");
    l.insert("{t}", "b", 0, 50, "'1'");
    l.run("ALTER TABLE {t} ADD COLUMN late VARCHAR");
    for s in ["{seg0}", "{seg1}"] {
        l.run(&format!("ALTER TABLE {s} ADD COLUMN late VARCHAR"));
    }
    let got = l.check("a new column");
    assert_eq!(got[0], rows(&["id", "v"]));
    assert_eq!(got[1], rows(&["id", "v"]));
    l.run("UPDATE {t} SET late = 'x' WHERE id = '1'");
    l.check("a value in it");

    // The type change drops the column and renames another to its name.
    Catalog::new(&l.conn)
        .retype_column("s", "T\"1", "v", LakeType::BigInt)
        .unwrap();
    l.check("retyped");
    // Dropped and added again: the old values are gone.
    for t in ["{t}", "{seg0}", "{seg1}"] {
        l.run(&format!(
            "ALTER TABLE {t} DROP COLUMN v; ALTER TABLE {t} ADD COLUMN v VARCHAR"
        ));
    }
    l.check("added again");
    l.insert("{t}", "none", 0, 2, "'x'");
    assert_eq!(l.check("and filled")[3], rows(&["id", "v"]));
}
