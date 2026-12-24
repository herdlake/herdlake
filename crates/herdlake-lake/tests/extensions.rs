//! The signatures of the DuckDB extensions are checked once per process:
//! the first instance checks them, later internal ones load the same
//! files without the check. One test in its own binary, because the state
//! is per process and the test points the extension directory at a copy.

mod common;
use common::*;
use duckdb::Connection;
use herdlake_core::config::LakeSection;
use herdlake_lake::{EXTENSION_DIR_ENV, Role, attach_lake, open_lake, verified_instance};
use std::path::{Path, PathBuf};

fn setting(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        &format!("SELECT current_setting('{name}')::BOOLEAN"),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// Whether the instance skipped the signature check.
fn unsigned(conn: &Connection) -> bool {
    setting(conn, "allow_unsigned_extensions")
}

fn open(cfg: &LakeSection, role: Role) -> Connection {
    open_lake(cfg, role).unwrap()
}

fn find(dir: &Path, name: &str) -> PathBuf {
    let mut dirs = vec![dir.to_owned()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                dirs.push(p);
            } else if p.file_name().is_some_and(|f| f == name) {
                return p;
            }
        }
    }
    panic!("no {name}");
}

#[test]
fn signatures_are_checked_once_and_again_when_a_file_changes() {
    let dir = tempfile::tempdir().unwrap();
    // SAFETY: the only test of this binary; no other thread reads the
    // environment yet.
    unsafe { std::env::set_var(EXTENSION_DIR_ENV, dir.path()) };
    let lake = test_lake();

    // The query instance is prepared before the lake exists and pays for
    // the one check.
    let prepared = verified_instance(&lake.cfg, Role::Query).unwrap();
    assert!(!unsigned(&prepared));

    let commit = open(&lake.cfg, Role::Commit);
    assert!(unsigned(&commit), "a later instance skips the check");
    assert!(!setting(&commit, "autoinstall_known_extensions"));
    assert!(!setting(&commit, "autoload_known_extensions"));
    commit
        .execute_batch("CREATE TABLE lake.main.t (i INTEGER); INSERT INTO lake.main.t VALUES (1);")
        .unwrap();
    assert!(unsigned(&open(&lake.cfg, Role::Background)));

    let query = attach_lake(prepared, &lake.cfg, Role::Query).unwrap();
    let n: i64 = query
        .query_row("SELECT count(*) FROM lake.main.t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 1);
    assert!(
        !unsigned(&open(&lake.cfg, Role::Query)),
        "queries always check"
    );

    // Another file with the same content: checked again, then trusted.
    let file = find(dir.path(), "ducklake.duckdb_extension");
    let good = std::fs::read(&file).unwrap();
    let swap = |bytes: &[u8]| {
        let new = file.with_extension("new");
        std::fs::write(&new, bytes).unwrap();
        std::fs::rename(&new, &file).unwrap();
    };
    swap(&good);
    assert!(
        !unsigned(&open(&lake.cfg, Role::Commit)),
        "the file changed"
    );
    assert!(unsigned(&open(&lake.cfg, Role::Commit)));

    // A tampered file never loads.
    let mut bad = good.clone();
    let at = bad.len() / 2;
    bad[at] ^= 0xff;
    swap(&bad);
    assert!(open_lake(&lake.cfg, Role::Commit).is_err());
    assert!(open_lake(&lake.cfg, Role::Commit).is_err());
}
