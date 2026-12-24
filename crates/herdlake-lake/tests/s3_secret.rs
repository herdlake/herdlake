mod common;

use herdlake_core::config::S3Section;

#[test]
fn the_session_token_reaches_the_duckdb_secret() {
    let mut lake = common::test_lake();
    lake.cfg.s3 = Some(S3Section {
        key_id: "key-123".to_owned(),
        secret: "secret-123".to_owned(),
        session_token: Some("tok-123-secret".to_owned()),
        endpoint: Some("127.0.0.1:1".to_owned()),
        region: "auto".to_owned(),
        url_style: "path".to_owned(),
        use_ssl: true,
    });
    let conn = lake.conn();
    let shown: String = conn
        .query_row(
            "SELECT secret_string FROM duckdb_secrets() WHERE name = 'lake_s3'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(shown.contains("session_token"), "{shown}");
    assert!(!shown.contains("tok-123-secret"), "{shown}");
}
