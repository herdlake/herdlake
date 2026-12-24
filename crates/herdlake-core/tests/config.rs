use herdlake_core::config::{Mode, SourceKind, Tenant};
use herdlake_core::{ConfigError, LakeType, load_config};
use std::io::Write;

fn write(text: &str) -> tempfile::NamedTempFile {
    let mut f = tempfile::NamedTempFile::new().unwrap();
    f.write_all(text.as_bytes()).unwrap();
    f
}

#[test]
fn defaults_and_env_references() {
    // SAFETY: tests in this file use distinct variable names.
    unsafe { std::env::set_var("HL_TEST_CFG_TOKEN", "secret-token") };
    let f = write(
        r#"
[lake]
catalog = "postgres:dbname=x"
data_path = "/tmp/lake"

[[source]]
name = "app"
kind = "d1"
account_id = "acc"
api_token = "${HL_TEST_CFG_TOKEN}"
match = "tenant-*"
columns = { "orders.total" = "bigint" }

[[source]]
name = "files"
kind = "sqlite"
path = "/data"
match = "*.db"
"#,
    );
    let c = load_config(f.path()).unwrap();
    assert_eq!(c.workspace_id, "default");
    assert_eq!(c.lake.memory_limit, "1GB");
    assert_eq!(c.ingest.commit_interval_ms, 1000);
    assert_eq!(c.ingest.buffer_max_bytes, 268_435_456);
    assert_eq!(c.ingest.per_db_batch_max, 5000);
    assert_eq!(c.ingest.snapshot_page_rows, 500);
    assert_eq!(c.ingest.fold_interval_ms, 5000);
    assert_eq!(c.ingest.offsets_compact_interval_s, 60);
    assert_eq!(c.maintenance.flush_rows, 50_000);
    assert_eq!(c.maintenance.rewrite_delete_ratio, 0.1);
    assert_eq!(c.maintenance.max_files_per_bucket, 8);
    assert_eq!(c.maintenance.partition_rows, 1_000_000);
    assert_eq!(c.maintenance.buckets, 16);
    assert_eq!(c.maintenance.maintenance_interval_s, 10);
    assert_eq!(c.maintenance.snapshot_retention_s, 3600);
    let s = &c.sources[0];
    assert_eq!(s.kind, SourceKind::D1);
    assert_eq!(s.api_token.as_deref(), Some("secret-token"));
    assert_eq!(s.mode, Mode::Poll);
    assert!(!s.auto_install);
    assert_eq!(s.api_share, 0.8);
    assert_eq!(s.min_interval_ms, 1000);
    assert_eq!(s.max_interval_s, 300);
    assert_eq!(s.tenant, Tenant::Name);
    assert_eq!(s.discover_interval_s, 60);
    assert_eq!(s.schema_check_interval_s, 3600);
    assert_eq!(s.concurrency, 32);
    assert_eq!(s.columns["orders.total"], LakeType::BigInt);
    assert!(c.sources[1].columns.is_empty());
    assert_eq!(c.sources[1].kind, SourceKind::Sqlite);
}

#[test]
fn a_missing_env_variable_names_the_variable_only() {
    let f = write(
        r#"
[lake]
catalog = "pre-${HL_TEST_CFG_ABSENT}-post"
data_path = "/tmp/lake"
"#,
    );
    let err = load_config(f.path()).unwrap_err();
    assert!(matches!(&err, ConfigError::MissingEnv(n) if n == "HL_TEST_CFG_ABSENT"));
    let msg = err.to_string();
    assert!(msg.contains("HL_TEST_CFG_ABSENT"));
    assert!(!msg.contains("pre-") && !msg.contains("post"));
}

#[test]
fn push_mode_parses() {
    let f = write(
        r#"
[lake]
catalog = "c"
data_path = "d"

[server]
push_token = "0123456789abcdef"

[[source]]
name = "t"
kind = "libsql"
mode = "push"
databases = [{ name = "a", url = "http://x", token = "t" }, { name = "b", url = "http://y" }]
"#,
    );
    let c = load_config(f.path()).unwrap();
    assert_eq!(c.sources[0].databases[0].token.as_deref(), Some("t"));
    assert_eq!(c.sources[0].databases[1].token, None);
    assert_eq!(c.sources[0].mode, Mode::Push);
    assert_eq!(c.sources[0].databases[0].name, "a");
}

#[test]
fn bad_sources_are_rejected() {
    for body in [
        "name = \"a\"\nkind = \"d1\"",
        "name = \"a\"\nkind = \"libsql\"",
        "name = \"a\"\nkind = \"sqlite\"\npath = \"/x\"",
        "name = \"a\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\ncolumns = { \"nodot\" = \"BIGINT\" }",
        "name = \"a\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\ncolumns = { \"t.c\" = \"NUMERIC\" }",
        // Names the lake reserves for itself, and an empty one.
        "name = \"_hl_x\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"",
        "name = \"_Herdlake\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"",
        "name = \"herdlake\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"",
        "name = \"\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"",
    ] {
        let f = write(&format!(
            "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[[source]]\n{body}\n"
        ));
        assert!(load_config(f.path()).is_err(), "{body}");
    }
}

#[test]
fn substituted_values_never_appear_in_errors() {
    // SAFETY: distinct variable name, set once.
    unsafe { std::env::set_var("HL_TEST_CFG_LEAK", "supersecret") };
    for body in [
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[ingest]\ncommit_interval_ms = \"${HL_TEST_CFG_LEAK}\"\n",
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[[source]]\nname = \"a\"\nkind = \"${HL_TEST_CFG_LEAK}\"\n",
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[[source]]\nname = \"a\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\ncolumns = { \"t.c\" = \"${HL_TEST_CFG_LEAK}\" }\n",
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[[source]]\nname = \"a\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\nmode = \"${HL_TEST_CFG_LEAK}\"\n",
    ] {
        let f = write(body);
        let err = load_config(f.path()).unwrap_err();
        assert!(!format!("{err} {err:?}").contains("supersecret"), "{err}");
    }
}

#[test]
fn awkward_secrets_do_not_leak_in_any_form() {
    let raw = "a\"b\\c\nsecr\tetzzqq";
    // SAFETY: distinct variable name, set once.
    unsafe { std::env::set_var("HL_TEST_CFG_AWKWARD", raw) };
    let head = "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n";
    for body in [
        format!("{head}[ingest]\ncommit_interval_ms = \"${{HL_TEST_CFG_AWKWARD}}\"\n"),
        format!("{head}[[source]]\nname = \"a\"\nkind = \"${{HL_TEST_CFG_AWKWARD}}\"\n"),
    ] {
        let f = write(&body);
        let err = load_config(f.path()).unwrap_err();
        let shown = format!("{err} {err:?}");
        for form in [raw.to_owned(), format!("{raw:?}")] {
            let chars: Vec<char> = form.chars().collect();
            for w in chars.windows(4) {
                let frag: String = w.iter().collect();
                assert!(
                    !shown.contains(&frag),
                    "fragment {frag:?} leaked in {shown}"
                );
            }
        }
    }
}

#[test]
fn lake_inlining_limit_follows_flush_rows_unless_set() {
    let f =
        write("[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[maintenance]\nflush_rows = 10000\n");
    let c = load_config(f.path()).unwrap();
    assert_eq!(c.lake.inlining_row_limit, Some(20_000));
    assert!(c.lake.s3.is_none());
    let f = write(
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\ninlining_row_limit = 7\n[maintenance]\nflush_rows = 10000\n",
    );
    assert_eq!(
        load_config(f.path()).unwrap().lake.inlining_row_limit,
        Some(7)
    );
}

#[test]
fn lake_s3_section_has_defaults_and_hides_the_secret() {
    // SAFETY: distinct variable name, set once.
    unsafe { std::env::set_var("HL_TEST_CFG_S3SECRET", "s3-secret-value") };
    let f = write(
        "[lake]\ncatalog = \"c\"\ndata_path = \"s3://b/p\"\n[lake.s3]\nkey_id = \"k\"\nsecret = \"${HL_TEST_CFG_S3SECRET}\"\nendpoint = \"127.0.0.1:34900\"\n",
    );
    let c = load_config(f.path()).unwrap();
    let s3 = c.lake.s3.as_ref().unwrap();
    assert_eq!(s3.secret, "s3-secret-value");
    assert_eq!(s3.region, "us-east-1");
    assert_eq!(s3.url_style, "vhost");
    assert!(s3.use_ssl);
    assert!(!format!("{c:?}").contains("s3-secret-value"));
}

#[test]
fn session_token_is_read_and_redacted() {
    let f = write(
        "[lake]\ncatalog = \"c\"\ndata_path = \"s3://b/p\"\n[lake.s3]\nkey_id = \"k\"\nsecret = \"s\"\nsession_token = \"abc-token-value\"\n",
    );
    let c = load_config(f.path()).unwrap();
    let s3 = c.lake.s3.as_ref().unwrap();
    assert_eq!(s3.session_token.as_deref(), Some("abc-token-value"));
    assert!(!format!("{s3:?}").contains("abc-token-value"));
    let f = write(
        "[lake]\ncatalog = \"c\"\ndata_path = \"s3://b/p\"\n[lake.s3]\nkey_id = \"k\"\nsecret = \"s\"\n",
    );
    assert!(
        load_config(f.path())
            .unwrap()
            .lake
            .s3
            .unwrap()
            .session_token
            .is_none()
    );
}

#[test]
fn lake_debug_hides_the_catalog_string() {
    let f = write("[lake]\ncatalog = \"postgresql://u:hunter2@h/db\"\ndata_path = \"d\"\n");
    let c = load_config(f.path()).unwrap();
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("hunter2"), "{dbg}");
    assert!(dbg.contains("data_path"));
}

#[test]
fn tenant_is_the_name_or_a_mapping_table() {
    let src = |tenant: &str| {
        format!(
            "[lake]\ncatalog = \"x\"\ndata_path = \"/tmp\"\n\n[[source]]\nname = \"s\"\nkind = \"sqlite\"\npath = \"/d\"\nmatch = \"*\"\n{tenant}\n"
        )
    };
    let c = load_config(write(&src("tenant = \"name\"")).path()).unwrap();
    assert_eq!(c.sources[0].tenant, Tenant::Name);
    let c = load_config(write(&src("tenant = { map = \"public.tenants\" }")).path()).unwrap();
    assert_eq!(
        c.sources[0].tenant,
        Tenant::Map("public.tenants".to_owned())
    );
    for bad in [
        "tenant = \"other\"",
        "tenant = { map = \"\" }",
        "tenant = { other = \"x\" }",
    ] {
        assert!(load_config(write(&src(bad)).path()).is_err(), "{bad}");
    }
    assert!(load_config(write(&src("concurrency = 0")).path()).is_err());
}

#[test]
fn snapshot_retention_and_buckets_are_checked() {
    let f = write(
        "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[maintenance]\nsnapshot_retention_s = 0\n",
    );
    assert_eq!(
        load_config(f.path())
            .unwrap()
            .maintenance
            .snapshot_retention_s,
        0
    );
    let f = write("[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n[maintenance]\nbuckets = 0\n");
    let e = load_config(f.path()).unwrap_err().to_string();
    assert!(e.contains("buckets"), "{e}");
}

#[test]
fn workspace_id_is_fixed_to_default() {
    let lake = "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n";
    let f = write(&format!("workspace_id = \"default\"\n{lake}"));
    assert_eq!(load_config(f.path()).unwrap().workspace_id, "default");
    for id in ["other", "", "Default"] {
        let f = write(&format!("workspace_id = \"{id}\"\n{lake}"));
        let err = load_config(f.path()).expect_err(id);
        let text = err.to_string();
        assert!(text.contains("workspace_id"), "{text}");
        assert!(text.contains("\"default\""), "{text}");
    }
}

const HEAD: &str = "[lake]\ncatalog = \"c\"\ndata_path = \"d\"\n";
const TOKEN: &str = "[server]\npush_token = \"0123456789abcdef\"\n";

fn load_text(text: &str) -> Result<herdlake_core::Config, ConfigError> {
    load_config(write(text).path())
}

#[test]
fn push_source_needs_a_push_token() {
    let e = load_text(&format!(
        "{HEAD}[[source]]\nname = \"a\"\nkind = \"do\"\nmode = \"push\"\n"
    ))
    .unwrap_err()
    .to_string();
    assert!(e.contains("server.push_token is required"), "{e}");
}

#[test]
fn a_short_push_token_is_refused_without_its_value() {
    let e = load_text(&format!(
        "{HEAD}[server]\npush_token = \"short-token\"\n[[source]]\nname = \"a\"\nkind = \"do\"\nmode = \"push\"\n"
    ))
    .unwrap_err();
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("at least 16 bytes"), "{shown}");
    assert!(!shown.contains("short-token"), "{shown}");
}

#[test]
fn server_hold_ms_above_5000_is_refused() {
    // A request that delivered a result waits at most 10 s from its start
    // for the commit; a longer hold would leave too little of that.
    let e = load_text(&format!("{HEAD}[server]\nhold_ms = 5001\n"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("server.hold_ms"), "{e}");
    assert!(e.contains("5000"), "{e}");
    let c = load_text(&format!("{HEAD}[server]\nhold_ms = 5000\n")).unwrap();
    assert_eq!(c.server.hold_ms, 5000);
}

#[test]
fn server_job_timeout_above_35_s_is_refused() {
    // The hub waits job_timeout + 10 s for an uninstall; the SDK 45 s.
    let e = load_text(&format!("{HEAD}[server]\njob_timeout_s = 36\n"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("server.job_timeout_s must be at most 35"), "{e}");
    let c = load_text(&format!("{HEAD}[server]\njob_timeout_s = 35\n")).unwrap();
    assert_eq!(c.server.job_timeout_s, 35);
}

#[test]
fn server_timings_of_zero_are_refused() {
    for key in ["hold_ms", "job_timeout_s", "pause_ttl_s"] {
        let e = load_text(&format!("{HEAD}[server]\n{key} = 0\n"))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(&format!("server.{key} must be at least 1")),
            "{e}"
        );
        let c = load_text(&format!("{HEAD}[server]\n{key} = 1\n"));
        assert!(c.is_ok(), "{key} = 1: {c:?}");
    }
}

#[test]
fn do_sources_must_push() {
    let e = load_text(&format!(
        "{HEAD}[[source]]\nname = \"a\"\nkind = \"do\"\nmode = \"poll\"\n"
    ))
    .unwrap_err()
    .to_string();
    assert!(e.contains("kind do only supports mode \"push\""), "{e}");
    let c = load_text(&format!(
        "{HEAD}{TOKEN}[[source]]\nname = \"a\"\nkind = \"do\"\nmode = \"push\"\n"
    ))
    .unwrap();
    assert_eq!(c.sources[0].kind, SourceKind::Do);
    assert!(!c.sources[0].push_fallback());
}

#[test]
fn push_sources_may_leave_out_platform_fields() {
    for kind in ["d1", "libsql", "sqlite"] {
        let c = load_text(&format!(
            "{HEAD}{TOKEN}[[source]]\nname = \"a\"\nkind = \"{kind}\"\nmode = \"push\"\n"
        ))
        .unwrap();
        assert!(!c.sources[0].push_fallback(), "{kind}");
    }
}

#[test]
fn push_fallback_follows_credentials() {
    let src = |body: &str| {
        load_text(&format!(
            "{HEAD}{TOKEN}[[source]]\nname = \"a\"\nmode = \"push\"\n{body}\n"
        ))
    };
    let c = src("kind = \"d1\"\naccount_id = \"x\"\napi_token = \"y\"").unwrap();
    assert!(c.sources[0].push_fallback());
    for body in [
        "kind = \"d1\"\naccount_id = \"x\"",
        "kind = \"d1\"\napi_token = \"y\"",
    ] {
        let e = src(body).unwrap_err().to_string();
        assert!(e.contains("account_id and api_token go together"), "{e}");
    }
    let c = src("kind = \"libsql\"\ndatabases = [{ name = \"a\", url = \"http://x\" }]").unwrap();
    assert!(c.sources[0].push_fallback());
    let c = src("kind = \"sqlite\"\npath = \"/x\"").unwrap();
    assert!(c.sources[0].push_fallback());
    assert_eq!(c.sources[0].match_glob.as_deref(), Some("*"));
    // A poll source never falls back.
    let c = load_text(&format!(
        "{HEAD}[[source]]\nname = \"a\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\n"
    ))
    .unwrap();
    assert!(!c.sources[0].push_fallback());
}

#[test]
fn server_defaults() {
    let c = load_text(HEAD).unwrap();
    assert_eq!(c.server.listen, "127.0.0.1:8080");
    assert_eq!(c.server.push_token, None);
    assert_eq!(c.server.max_body_bytes, 33_554_432);
    assert_eq!(c.server.hold_ms, 2000);
    assert_eq!(c.server.job_timeout_s, 30);
    assert_eq!(c.server.pause_ttl_s, 600);
}

#[test]
fn debug_output_hides_the_push_token() {
    let c = load_text(&format!(
        "{HEAD}[server]\npush_token = \"very-secret-push-token\"\n"
    ))
    .unwrap();
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("very-secret-push-token"), "{dbg}");
    assert!(dbg.contains("<set>"), "{dbg}");
}

#[test]
fn debug_output_hides_the_source_tokens() {
    let c = load_text(&format!(
        "{HEAD}[[source]]\nname = \"d\"\nkind = \"d1\"\naccount_id = \"acct\"\nmatch = \"*\"\n\
         api_token = \"very-secret-api-token\"\n\n\
         [[source]]\nname = \"l\"\nkind = \"libsql\"\n\
         databases = [{{ name = \"a\", url = \"http://x\", token = \"very-secret-libsql-token\" }}]\n"
    ))
    .unwrap();
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("very-secret-api-token"), "{dbg}");
    assert!(!dbg.contains("very-secret-libsql-token"), "{dbg}");
    assert!(dbg.contains("acct"), "{dbg}");
    assert!(dbg.contains("<set>"), "{dbg}");
}

#[test]
fn query_section_defaults() {
    let c = load_text(HEAD).unwrap();
    assert_eq!(c.query.threads, 4);
    assert_eq!(c.query.memory_limit, "2GB");
    assert_eq!(c.query.timeout_s, 30);
    assert_eq!(c.query.max_concurrency, 8);
    assert_eq!(c.query.max_rows, 100_000);
    assert_eq!(c.query.max_sql_bytes, 1_048_576);
    assert_eq!(c.server.pg_listen, "127.0.0.1:5433");
    assert_eq!(c.server.query_token, None);
}

#[test]
fn query_token_rules() {
    let e = load_text(&format!(
        "{HEAD}[server]\nquery_token = \"short-query-tok\"\n"
    ))
    .unwrap_err();
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("server.query_token"), "{shown}");
    assert!(shown.contains("at least 16 bytes"), "{shown}");
    assert!(!shown.contains("short-query-tok"), "{shown}");

    let e = load_text(&format!(
        "{HEAD}[server]\npush_token = \"0123456789abcdef\"\nquery_token = \"0123456789abcdef\"\n"
    ))
    .unwrap_err();
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("server.query_token"), "{shown}");
    assert!(!shown.contains("0123456789abcdef"), "{shown}");

    let c = load_text(&format!(
        "{HEAD}[server]\npush_token = \"0123456789abcdef\"\nquery_token = \"fedcba9876543210\"\n"
    ))
    .unwrap();
    assert_eq!(c.server.query_token.as_deref(), Some("fedcba9876543210"));
}

#[test]
fn query_bounds() {
    for (key, value) in [
        ("timeout_s", "0"),
        ("timeout_s", "3601"),
        ("max_concurrency", "0"),
        ("max_rows", "0"),
        ("threads", "0"),
        ("max_sql_bytes", "0"),
    ] {
        let e = load_text(&format!("{HEAD}[query]\n{key} = {value}\n")).unwrap_err();
        let shown = e.to_string();
        assert!(
            shown.contains(&format!("query.{key}")),
            "{key}={value}: {shown}"
        );
    }
    let c = load_text(&format!(
        "{HEAD}[query]\ntimeout_s = 3600\nmax_concurrency = 1\nmax_rows = 1\nthreads = 1\nmax_sql_bytes = 1\n"
    ))
    .unwrap();
    assert_eq!(c.query.timeout_s, 3600);
    assert_eq!(c.query.threads, 1);
    assert_eq!(c.query.max_sql_bytes, 1);
}

#[test]
fn server_debug_hides_query_token() {
    let c = load_text(&format!(
        "{HEAD}[server]\nquery_token = \"very-secret-query-token\"\n"
    ))
    .unwrap();
    let dbg = format!("{:?}", c.server);
    assert!(!dbg.contains("very-secret-query-token"), "{dbg}");
    assert!(dbg.contains("<set>"), "{dbg}");
}

#[test]
fn source_names_the_query_engine_reserves_are_refused() {
    for name in [
        "lake",
        "System",
        "temp",
        "main",
        "memory",
        "information_schema",
        "PG_CATALOG",
        "_x",
        "_",
    ] {
        let e = load_text(&format!(
            "{HEAD}[[source]]\nname = \"{name}\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\n"
        ))
        .map(|_| ())
        .unwrap_err()
        .to_string();
        assert!(e.contains("reserved"), "{name}: {e}");
    }
    // Queries could never name a table of these.
    for name in ["a.b", "a:b", "a/b", ".", "x."] {
        let e = load_text(&format!(
            "{HEAD}[[source]]\nname = \"{name}\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\n"
        ))
        .map(|_| ())
        .unwrap_err()
        .to_string();
        assert!(e.contains("must not contain"), "{name}: {e}");
    }
    load_text(&format!(
        "{HEAD}[[source]]\nname = \"lakes\"\nkind = \"sqlite\"\npath = \"/x\"\nmatch = \"*\"\n"
    ))
    .unwrap();
}

#[test]
fn admin_token_rules() {
    let e = load_text(&format!(
        "{HEAD}[server]\nadmin_token = \"short-admin-tok\"\n"
    ))
    .unwrap_err();
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("server.admin_token"), "{shown}");
    assert!(shown.contains("at least 16 bytes"), "{shown}");
    assert!(!shown.contains("short-admin-tok"), "{shown}");

    for other in ["push_token", "query_token"] {
        let e = load_text(&format!(
            "{HEAD}[server]\n{other} = \"0123456789abcdef\"\nadmin_token = \"0123456789abcdef\"\n"
        ))
        .unwrap_err();
        let shown = format!("{e} {e:?}");
        assert!(shown.contains("server.admin_token"), "{shown}");
        assert!(!shown.contains("0123456789abcdef"), "{shown}");
    }

    let c = load_text(&format!(
        "{HEAD}[server]\npush_token = \"0123456789abcdef\"\nquery_token = \"abcdef0123456789\"\nadmin_token = \"fedcba9876543210\"\n"
    ))
    .unwrap();
    assert_eq!(c.server.admin_token.as_deref(), Some("fedcba9876543210"));
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("fedcba9876543210"), "{dbg}");
    assert_eq!(load_text(HEAD).unwrap().server.admin_token, None);
}

const S3: &str = "[lake.s3]\nkey_id = \"k\"\nsecret = \"s\"\n";

#[test]
fn iceberg_section_defaults_and_limits() {
    let base = "[iceberg]\nuri = \"http://127.0.0.1:1\"\nwarehouse = \"w\"\n";
    assert!(load_text(HEAD).unwrap().iceberg.is_none());

    let c = load_text(&format!("{HEAD}{S3}{base}")).unwrap();
    let ice = c.iceberg.as_ref().unwrap();
    assert_eq!(ice.uri.as_deref(), Some("http://127.0.0.1:1"));
    assert_eq!(ice.warehouse.as_deref(), Some("w"));
    assert_eq!(ice.interval_s, 300);
    assert_eq!(ice.snapshot_retention_s, 86400);
    assert_eq!(ice.namespace_prefix, "");
    assert_eq!(ice.token, None);
    // Falls back to the lake credentials.
    assert_eq!(ice.storage(&c.lake).key_id, "k");

    // The iceberg credentials win over the lake ones.
    let c = load_text(&format!(
        "{HEAD}{S3}{base}[iceberg.s3]\nkey_id = \"ik\"\nsecret = \"is\"\n"
    ))
    .unwrap();
    assert_eq!(c.iceberg.as_ref().unwrap().storage(&c.lake).key_id, "ik");

    // Only [iceberg.s3] is enough.
    let c = load_text(&format!(
        "{HEAD}{base}[iceberg.s3]\nkey_id = \"ik\"\nsecret = \"is\"\n"
    ))
    .unwrap();
    assert_eq!(c.iceberg.as_ref().unwrap().storage(&c.lake).key_id, "ik");

    for bad in [
        "interval_s = 59\n",
        "interval_s = 86401\n",
        "interval_s = 600\nsnapshot_retention_s = 599\n",
    ] {
        // Keys must come before the [iceberg.s3] table, so put them in the base.
        let text = format!("{HEAD}{S3}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\n{bad}");
        let e = load_text(&text).unwrap_err().to_string();
        assert!(e.contains("iceberg."), "{bad}: {e}");
    }
    let c = load_text(&format!(
        "{HEAD}{S3}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\ninterval_s = 60\nsnapshot_retention_s = 60\nnamespace_prefix = \"hl_\"\n"
    ))
    .unwrap();
    assert_eq!(c.iceberg.unwrap().namespace_prefix, "hl_");

    let e = load_text(&format!("{HEAD}{base}")).unwrap_err().to_string();
    assert!(e.contains("iceberg needs s3 credentials"), "{e}");
}

#[test]
fn iceberg_auth_settings_are_checked() {
    let base = "[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\n";
    let keys = "[iceberg.s3]\nkey_id = \"ik\"\nsecret = \"is\"\n";
    let sigv4 = "auth = \"sigv4\"\nsigning_name = \"glue\"\nsigning_region = \"us-east-1\"\n";

    let c = load_text(&format!("{HEAD}{S3}{base}")).unwrap();
    let ice = c.iceberg.unwrap();
    assert_eq!(ice.auth(), "bearer");
    assert_eq!((ice.signing_name, ice.signing_region), (None, None));
    assert_eq!(ice.location, None);
    assert!(ice.cleanup);

    let c = load_text(&format!(
        "{HEAD}{base}{sigv4}cleanup = false\nlocation = \"s3://b/x/\"\n{keys}"
    ))
    .unwrap();
    let ice = c.iceberg.unwrap();
    assert_eq!(ice.auth(), "sigv4");
    assert_eq!(ice.signing_name.as_deref(), Some("glue"));
    assert_eq!(ice.signing_region.as_deref(), Some("us-east-1"));
    assert_eq!(ice.location.as_deref(), Some("s3://b/x/"));
    assert!(!ice.cleanup);

    for (settings, tables, field) in [
        (
            "auth = \"sigv4\"\nsigning_region = \"r\"\n",
            keys,
            "iceberg.signing_name",
        ),
        (
            "auth = \"sigv4\"\nsigning_name = \"glue\"\n",
            keys,
            "iceberg.signing_region",
        ),
        (&format!("{sigv4}token = \"t\"\n"), keys, "iceberg.token"),
        (sigv4, "", "[iceberg.s3]"),
        ("auth = \"oauth\"\n", keys, "iceberg.auth"),
        ("location = \"bucket/x/\"\n", keys, "iceberg.location"),
        ("location = \"s3://b/x\"\n", keys, "iceberg.location"),
    ] {
        // [lake.s3] is present: it must not stand in for [iceberg.s3].
        let text = format!("{HEAD}{S3}{base}{settings}{tables}");
        let e = load_text(&text).expect_err(settings).to_string();
        assert!(e.contains(field), "{settings}: {e}");
    }
}

#[test]
fn postgres_catalog_settings_are_checked() {
    // SAFETY: tests in this file use distinct variable names.
    unsafe { std::env::set_var("HL_TEST_ICE_PG_PASSWORD", "pg-secret-value") };
    let base = "[iceberg]\ncatalog = \"postgres\"\n";
    let connection = "connection = \"postgresql://u:${HL_TEST_ICE_PG_PASSWORD}@h/db?options=-c%20search_path%3Diceberg\"\n";
    let name = "catalog_name = \"ws_1\"\n";
    let location = "location = \"s3://b/_iceberg/\"\n";

    let c = load_text(&format!("{HEAD}{S3}{base}{connection}{name}{location}")).unwrap();
    let ice = c.iceberg.as_ref().unwrap();
    assert_eq!(ice.catalog, "postgres");
    assert_eq!(
        ice.connection.as_deref(),
        Some("postgresql://u:pg-secret-value@h/db?options=-c%20search_path%3Diceberg")
    );
    assert_eq!(ice.catalog_name.as_deref(), Some("ws_1"));
    assert_eq!(ice.location.as_deref(), Some("s3://b/_iceberg/"));
    assert_eq!((&ice.uri, &ice.warehouse), (&None, &None));
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("pg-secret-value"), "{dbg}");

    // The default is the REST catalog, which needs its address.
    let rest = load_text(&format!(
        "{HEAD}{S3}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\n"
    ))
    .unwrap();
    assert_eq!(rest.iceberg.unwrap().catalog, "rest");

    for (settings, field) in [
        (format!("{name}{location}"), "iceberg.connection"),
        (format!("{connection}{location}"), "iceberg.catalog_name"),
        (format!("{connection}{name}"), "iceberg.location"),
        (
            format!("{connection}{name}{location}uri = \"u\"\n"),
            "iceberg.uri",
        ),
        (
            format!("{connection}{name}{location}warehouse = \"w\"\n"),
            "iceberg.warehouse",
        ),
        (
            format!("{connection}{name}{location}token = \"t\"\n"),
            "iceberg.token",
        ),
        (
            format!("{connection}{name}{location}auth = \"bearer\"\n"),
            "iceberg.auth",
        ),
        (
            format!("{connection}{location}catalog_name = \"\"\n"),
            "iceberg.catalog_name",
        ),
    ] {
        let text = format!("{HEAD}{S3}{base}{settings}");
        let e = load_text(&text).expect_err(&settings).to_string();
        assert!(e.contains(field), "{settings}: {e}");
        assert!(!e.contains("pg-secret-value"), "{e}");
    }
    for (settings, field) in [
        ("uri = \"u\"\n", "iceberg.warehouse"),
        ("warehouse = \"w\"\n", "iceberg.uri"),
        (
            "uri = \"u\"\nwarehouse = \"w\"\nconnection = \"c\"\n",
            "iceberg.connection",
        ),
        (
            "uri = \"u\"\nwarehouse = \"w\"\ncatalog_name = \"n\"\n",
            "iceberg.catalog_name",
        ),
        (
            "catalog = \"jdbc\"\nuri = \"u\"\nwarehouse = \"w\"\n",
            "iceberg.catalog",
        ),
    ] {
        let text = format!("{HEAD}{S3}[iceberg]\n{settings}");
        let e = load_text(&text).expect_err(settings).to_string();
        assert!(e.contains(field), "{settings}: {e}");
    }

    // Its connection counts against the lake's catalog connections.
    let threads = "[query]\nthreads = 2\n";
    let pg = format!("{base}{connection}{name}{location}");
    let capped = |n: u32| {
        format!(
            "{}{S3}{threads}{pg}",
            HEAD.replacen(
                "[lake]\n",
                &format!("[lake]\ncatalog_max_connections = {n}\n"),
                1
            )
        )
    };
    let e = load_text(&capped(13)).unwrap_err().to_string();
    assert!(
        e.contains("lake.catalog_max_connections must be at least 14"),
        "{e}"
    );
    assert!(e.contains("4 for the Iceberg publisher"), "{e}");
    let c = load_text(&capped(14)).unwrap();
    assert_eq!(c.lake.catalog_max_connections, Some(14));
    assert_eq!(c.iceberg.as_ref().unwrap().catalog_connections(), 4);
    assert_eq!(
        herdlake_core::config::min_catalog_connections(2, c.iceberg.as_ref()),
        14
    );
    let rest = load_text(&format!(
        "{HEAD}{S3}{threads}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\n"
    ))
    .unwrap();
    assert_eq!(
        herdlake_core::config::min_catalog_connections(2, rest.iceberg.as_ref()),
        13
    );
    assert_eq!(herdlake_core::config::min_catalog_connections(2, None), 10);
}

#[test]
fn iceberg_token_uses_the_environment_and_stays_hidden() {
    // SAFETY: tests in this file use distinct variable names.
    unsafe { std::env::set_var("HL_TEST_ICE_TOKEN", "ice-secret-value") };
    let c = load_text(&format!(
        "{HEAD}{S3}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\ntoken = \"${{HL_TEST_ICE_TOKEN}}\"\n"
    ))
    .unwrap();
    assert_eq!(
        c.iceberg.as_ref().unwrap().token.as_deref(),
        Some("ice-secret-value")
    );
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("ice-secret-value"), "{dbg}");

    let e = load_text(&format!(
        "{HEAD}{S3}[iceberg]\nuri = \"u\"\nwarehouse = \"w\"\ntoken = \"${{HL_TEST_ICE_MISSING}}\"\n"
    ))
    .unwrap_err()
    .to_string();
    assert!(e.contains("HL_TEST_ICE_MISSING"), "{e}");
}

#[test]
fn changes_retention_days_is_optional_and_positive() {
    assert_eq!(
        load_text(HEAD).unwrap().maintenance.changes_retention_days,
        None
    );
    let c = load_text(&format!(
        "{HEAD}[maintenance]\nchanges_retention_days = 30\n"
    ))
    .unwrap();
    assert_eq!(c.maintenance.changes_retention_days, Some(30));
    let e = load_text(&format!(
        "{HEAD}[maintenance]\nchanges_retention_days = 0\n"
    ))
    .unwrap_err()
    .to_string();
    assert!(e.contains("changes_retention_days"), "{e}");
}

#[test]
fn cache_trims_run_every_5_minutes_unless_set() {
    assert_eq!(
        load_text(HEAD).unwrap().maintenance.cache_trim_interval_s,
        300
    );
    let c = load_text(&format!("{HEAD}[maintenance]\ncache_trim_interval_s = 0\n")).unwrap();
    assert_eq!(c.maintenance.cache_trim_interval_s, 0);
    for ok in [60, 86_400] {
        let c = load_text(&format!(
            "{HEAD}[maintenance]\ncache_trim_interval_s = {ok}\n"
        ))
        .unwrap();
        assert_eq!(c.maintenance.cache_trim_interval_s, ok);
    }
    for bad in ["1", "59", "86401", "9223372036854775807"] {
        let e = load_text(&format!(
            "{HEAD}[maintenance]\ncache_trim_interval_s = {bad}\n"
        ))
        .unwrap_err()
        .to_string();
        assert!(e.contains("cache_trim_interval_s"), "{bad}: {e}");
    }
}

/// The sections of the README's configuration reference, in TOML spelling
/// (`""` is the top level, `source` the `[[source]]` tables).
const README_SECTIONS: [&str; 10] = [
    "",
    "lake",
    "lake.s3",
    "ingest",
    "maintenance",
    "server",
    "query",
    "iceberg",
    "iceberg.s3",
    "source",
];

/// The smallest configuration that has every section: (section, field,
/// TOML value).
const README_BASE: [(&str, &str, &str); 12] = [
    ("lake", "catalog", "\"postgres:dbname=readme\""),
    ("lake", "data_path", "\"/tmp/herdlake-readme/\""),
    ("lake.s3", "key_id", "\"k\""),
    ("lake.s3", "secret", "\"s\""),
    ("iceberg", "uri", "\"http://127.0.0.1:1\""),
    ("iceberg", "warehouse", "\"w\""),
    ("iceberg.s3", "key_id", "\"k\""),
    ("iceberg.s3", "secret", "\"s\""),
    ("source", "name", "\"app\""),
    ("source", "kind", "\"sqlite\""),
    ("source", "path", "\"/tmp/herdlake-readme\""),
    ("source", "match", "\"*\""),
];

/// One row of a configuration table in the README.
#[derive(Debug)]
struct ReadmeField {
    section: String,
    field: String,
    /// The Default column as written.
    default: String,
}

impl ReadmeField {
    /// The default as a TOML value when the column holds one in backticks.
    fn literal(&self) -> Option<&str> {
        let d = self.default.as_str();
        let inner = d.strip_prefix('`')?.strip_suffix('`')?;
        (!inner.contains('`')).then_some(inner)
    }
}

/// The rows of every table under `## Configuration reference`. A `###`
/// heading names the sections its table describes as `[x]` in backticks
/// (or "Top level"); tables under other headings are skipped.
fn readme_fields() -> Vec<ReadmeField> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md");
    let text = std::fs::read_to_string(path).expect("oss/README.md exists");
    let mut fields = Vec::new();
    let mut inside = false;
    let mut sections: Vec<String> = Vec::new();
    for line in text.lines() {
        if let Some(h) = line.strip_prefix("## ") {
            inside = h.trim() == "Configuration reference";
            sections.clear();
            continue;
        }
        if !inside {
            continue;
        }
        if let Some(h) = line.strip_prefix("### ") {
            sections = if h.trim() == "Top level" {
                vec![String::new()]
            } else {
                h.split('`')
                    .skip(1)
                    .step_by(2)
                    .filter(|s| s.starts_with('['))
                    .map(|s| s.trim_matches(|c| c == '[' || c == ']').to_owned())
                    .collect()
            };
            continue;
        }
        let Some(row) = line.strip_prefix('|') else {
            continue;
        };
        let cells: Vec<&str> = row.split('|').map(str::trim).collect();
        if cells.len() < 3 {
            continue;
        }
        let Some(field) = cells[0].strip_prefix('`').and_then(|f| f.strip_suffix('`')) else {
            continue; // the header and separator rows
        };
        for s in &sections {
            fields.push(ReadmeField {
                section: s.clone(),
                field: field.to_owned(),
                default: cells[1].to_owned(),
            });
        }
    }
    fields
}

/// A configuration made of [`README_BASE`] without `without`, plus `extra`
/// (section, field, TOML value).
fn readme_config(without: Option<(&str, &str)>, extra: Option<(&str, &str, &str)>) -> String {
    let mut text = String::new();
    for section in README_SECTIONS {
        match section {
            "" => {}
            "source" => text.push_str("[[source]]\n"),
            s => text.push_str(&format!("[{s}]\n")),
        }
        let lines = README_BASE
            .iter()
            .copied()
            .chain(extra)
            .filter(|(s, f, _)| *s == section && Some((*s, *f)) != without);
        for (_, field, value) in lines {
            text.push_str(&format!("{field} = {value}\n"));
        }
    }
    text
}

/// The fields of a configuration as `{:#?}` shows them, keyed by (section,
/// field) in TOML spelling, with the value as printed.
fn debug_fields(
    config: &herdlake_core::Config,
) -> std::collections::BTreeMap<(String, String), String> {
    let text = format!("{config:#?}");
    let mut fields = std::collections::BTreeMap::new();
    let mut stack: Vec<(usize, String)> = Vec::new();
    for line in text.lines() {
        let indent = line.len() - line.trim_start().len();
        let Some((name, value)) = line.trim_start().split_once(": ") else {
            continue;
        };
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            continue;
        }
        while stack.last().is_some_and(|(i, _)| *i >= indent) {
            stack.pop();
        }
        let parent: Vec<&str> = stack.iter().map(|(_, n)| n.as_str()).collect();
        let section = match parent.join(".").as_str() {
            "sources" => "source".to_owned(),
            p => p.to_owned(),
        };
        let field = match name {
            "match_glob" => "match",
            n => n,
        };
        // A field that holds a section of its own, such as `lake.s3`.
        let path = if section.is_empty() {
            field.to_owned()
        } else {
            format!("{section}.{field}")
        };
        let is_section = README_SECTIONS.contains(&path.as_str()) || path == "sources";
        if README_SECTIONS.contains(&section.as_str()) && !is_section {
            fields.insert(
                (section, field.to_owned()),
                value.trim_end_matches(',').to_owned(),
            );
        }
        stack.push((indent, name.to_owned()));
    }
    fields
}

#[test]
fn readme_config_reference_matches_the_code() {
    let rows = readme_fields();
    for section in README_SECTIONS {
        assert!(
            rows.iter().any(|r| r.section == section),
            "the README documents no field of section {section:?}"
        );
    }
    let base = load_text(&readme_config(None, None)).expect("the base configuration loads");
    let code = debug_fields(&base);
    let documented: std::collections::BTreeSet<(String, String)> = rows
        .iter()
        .map(|r| (r.section.clone(), r.field.clone()))
        .collect();
    let in_code: std::collections::BTreeSet<(String, String)> = code.keys().cloned().collect();
    let undocumented: Vec<_> = in_code.difference(&documented).collect();
    assert!(
        undocumented.is_empty(),
        "fields missing from the README: {undocumented:?}"
    );
    let unknown: Vec<_> = documented.difference(&in_code).collect();
    assert!(
        unknown.is_empty(),
        "README fields the code does not have: {unknown:?}"
    );

    let base_debug = format!("{base:?}");
    let mut checked = 0;
    for r in &rows {
        let in_base = README_BASE
            .iter()
            .any(|(s, f, _)| *s == r.section && *f == r.field);
        if let Some(value) = r.literal() {
            assert!(
                !in_base,
                "{r:?}: the test's base configuration sets this field"
            );
            let text = readme_config(None, Some((&r.section, &r.field, value)));
            let with = load_text(&text).unwrap_or_else(|e| panic!("{r:?} does not load: {e}"));
            assert_eq!(
                format!("{with:?}"),
                base_debug,
                "{r:?}: the README default differs from the code's"
            );
            checked += 1;
        } else if r.default == "none" && !in_base {
            let value = &code[&(r.section.clone(), r.field.clone())];
            assert_eq!(value, "None", "{r:?}: the code has a default");
            checked += 1;
        } else if r.default == "required" {
            assert!(in_base, "{r:?}: the test's base configuration lacks it");
            let text = readme_config(Some((&r.section, &r.field)), None);
            assert!(
                load_text(&text).is_err(),
                "{r:?}: the configuration loads without it"
            );
            checked += 1;
        }
    }
    assert!(checked >= 50, "only {checked} defaults were checked");
}

#[test]
fn catalog_max_connections_is_off_by_default_and_fits_one_query() {
    assert_eq!(load_text(HEAD).unwrap().lake.catalog_max_connections, None);
    // The default query.threads (4) needs 12.
    let lake = HEAD.replacen("[lake]\n", "[lake]\ncatalog_max_connections = 12\n", 1);
    assert_eq!(
        load_text(&lake).unwrap().lake.catalog_max_connections,
        Some(12)
    );
    let low = HEAD.replacen("[lake]\n", "[lake]\ncatalog_max_connections = 11\n", 1);
    let e = load_text(&low).unwrap_err().to_string();
    assert!(
        e.contains("lake.catalog_max_connections must be at least 12"),
        "{e}"
    );
    let fewer_threads = format!("{low}[query]\nthreads = 3\n");
    assert_eq!(
        load_text(&fewer_threads)
            .unwrap()
            .lake
            .catalog_max_connections,
        Some(11)
    );
}

#[test]
fn the_iceberg_publisher_needs_three_more_catalog_connections() {
    let ice = "[iceberg]\nuri = \"http://127.0.0.1:1\"\nwarehouse = \"w\"\n";
    let capped = |n: u32| {
        format!(
            "{}{S3}[query]\nthreads = 2\n{ice}",
            HEAD.replacen(
                "[lake]\n",
                &format!("[lake]\ncatalog_max_connections = {n}\n"),
                1
            )
        )
    };
    // Its instance (one thread and its transaction) and its rewrite lock.
    let e = load_text(&capped(12)).unwrap_err().to_string();
    assert!(
        e.contains("lake.catalog_max_connections must be at least 13"),
        "{e}"
    );
    assert_eq!(
        load_text(&capped(13)).unwrap().lake.catalog_max_connections,
        Some(13)
    );
}

#[test]
fn stop_round_settings_have_defaults_and_a_bounded_budget() {
    let m = load_text(HEAD).unwrap().maintenance;
    assert_eq!((m.stop_round_after_s, m.stop_round_budget_s), (3600, 30));
    let off = load_text(&format!("{HEAD}[maintenance]\nstop_round_after_s = 0\n")).unwrap();
    assert_eq!(off.maintenance.stop_round_after_s, 0);
    for bad in [0, 601] {
        let e = load_text(&format!(
            "{HEAD}[maintenance]\nstop_round_budget_s = {bad}\n"
        ))
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("maintenance.stop_round_budget_s must be between 1 and 600"),
            "{e}"
        );
    }
}

#[test]
fn a_config_source_is_a_file_or_an_environment_variable() {
    use herdlake_core::ConfigSource;
    assert_eq!(
        "herdlake.toml".parse::<ConfigSource>(),
        Ok(ConfigSource::File("herdlake.toml".into()))
    );
    assert_eq!(
        "env:HL_CONF".parse::<ConfigSource>(),
        Ok(ConfigSource::Env("HL_CONF".into()))
    );
    assert!("env:".parse::<ConfigSource>().is_err());
    // SAFETY: no other test of this binary reads these variables.
    unsafe {
        std::env::set_var(
            "HL_TEST_SOURCE_CONF",
            format!("{HEAD}[maintenance]\nflush_rows = 7\n"),
        );
    }
    let c = load_config(ConfigSource::Env("HL_TEST_SOURCE_CONF".into())).unwrap();
    assert_eq!(c.maintenance.flush_rows, 7);
    let e = load_config(ConfigSource::Env("HL_TEST_SOURCE_UNSET".into())).unwrap_err();
    assert_eq!(
        e.to_string(),
        "environment variable HL_TEST_SOURCE_UNSET is not set"
    );
}
