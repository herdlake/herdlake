//! `disable_sqlite_memstatus` must run before SQLite is initialized, so it
//! has a test binary (a process) of its own with this single test.

use herdlake_sources::disable_sqlite_memstatus;

#[test]
fn memory_statistics_are_off_when_disabled_before_first_use() {
    // SAFETY: the only test of this binary; nothing else uses SQLite yet.
    assert!(unsafe { disable_sqlite_memstatus() });
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t (v TEXT); INSERT INTO t VALUES (hex(randomblob(4096)));")
        .unwrap();
    let (mut current, mut highwater) = (0i64, 0i64);
    let rc = unsafe {
        rusqlite::ffi::sqlite3_status64(
            rusqlite::ffi::SQLITE_STATUS_MEMORY_USED,
            &mut current,
            &mut highwater,
            0,
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    // Without statistics SQLite does not count its memory.
    assert_eq!((current, highwater), (0, 0));
    // Once initialized, SQLite refuses the setting.
    assert!(!unsafe { disable_sqlite_memstatus() });
}
