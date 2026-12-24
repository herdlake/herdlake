//! The Postgres protocol server, with tokio-postgres and the local psql,
//! over a real lake.

mod common;

use std::error::Error as _;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use common::*;
use futures::{StreamExt, pin_mut};
use herdlake_core::config::QuerySection;
use herdlake_core::{Op, Table};
use herdlake_ingest::{Committer, Layouts};
use herdlake_query::QueryEngine;
use herdlake_query::pg::{MAX_CONNECTIONS, serve_pg};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const TOKEN: &str = "pg-test-query-token-0123456789";
const PUSH_TOKEN: &str = "pg-test-push-token-0123456789";
const PSQL: &str = "/opt/homebrew/bin/psql";
/// Runs for minutes unless interrupted.
const SLOW: &str = "SELECT count(*) FROM range(1000000000) a, range(1000000) b \
                    WHERE (a.range * 31 + b.range) % 1000003 = 7";

fn t() -> Table {
    table("t", &[("id", "INTEGER"), ("name", "TEXT")], &["id"])
}

fn row(seq: i64, id: i64, name: &str) -> herdlake_ingest::Decoded {
    let pk = format!("i:{id}");
    let name = format!("t:{name}");
    change("d1", &t(), seq, Op::Insert, &[&pk], Some(&[&pk, &name]))
}

/// A lake with `src.t` holding (1, a), (2, b), (3, c), and a server on a
/// free port.
struct Server {
    rt: Runtime,
    addr: SocketAddr,
    engine: Arc<QueryEngine>,
    stop: Option<oneshot::Sender<()>>,
    _seed: (Committer, Layouts),
    _lake: TestLake,
}

impl Server {
    fn start(cfg: QuerySection) -> Self {
        let lake = test_lake();
        let conn = lake.conn();
        let l = layouts(&conn, &[t()]);
        let mut committer = Committer::open(conn).unwrap();
        commit(
            &mut committer,
            &l,
            vec![row(1, 1, "a"), row(2, 2, "b"), row(3, 3, "c")],
        );
        let engine = Arc::new(engine(&lake, &cfg, Arc::new(Pending::default())));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(TcpListener::bind("127.0.0.1:0"))
            .expect("binding a free port");
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        rt.spawn(serve_pg(
            listener,
            engine.clone(),
            TOKEN.to_owned(),
            async {
                let _ = stopped.await;
            },
        ));
        Server {
            rt,
            addr,
            engine,
            stop: Some(stop),
            _seed: (committer, l),
            _lake: lake,
        }
    }

    async fn connect_as(&self, password: &str) -> Result<Client, tokio_postgres::Error> {
        let (client, conn) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(self.addr.port())
            .user("herdlake")
            .dbname("herdlake")
            .password(password)
            .connect_timeout(Duration::from_secs(10))
            .connect(NoTls)
            .await?;
        tokio::spawn(conn);
        Ok(client)
    }

    async fn connect(&self) -> Client {
        self.connect_as(TOKEN).await.expect("connecting")
    }

    fn psql(&self, command: &str) -> std::process::Output {
        Command::new(PSQL)
            .arg(format!(
                "host=127.0.0.1 port={} user=herdlake dbname=herdlake require_auth=scram-sha-256",
                self.addr.port()
            ))
            .args(["-X", "-A", "-t", "-c", command])
            .env("PGPASSWORD", TOKEN)
            .env("PGCONNECT_TIMEOUT", "10")
            .output()
            .expect("running psql")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

fn sqlstate(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.code().code().to_owned())
        .unwrap_or_else(|| format!("no db error: {e:?}"))
}

fn simple_rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
            }
            _ => None,
        })
        .collect()
}

/// NUMERIC in the binary format, as its decimal text.
struct Numeric(String);

impl<'a> FromSql<'a> for Numeric {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let word = |i: usize| i16::from_be_bytes([raw[2 * i], raw[2 * i + 1]]);
        let (ndigits, weight, sign, dscale) = (word(0), word(1), word(2) as u16, word(3));
        let digits: Vec<i64> = (0..ndigits as usize).map(|i| word(4 + i).into()).collect();
        let mut int = String::new();
        let mut frac = String::new();
        for (i, d) in digits.iter().enumerate() {
            let pos = i64::from(weight) - i as i64;
            if pos >= 0 {
                int.push_str(&if int.is_empty() {
                    d.to_string()
                } else {
                    format!("{d:04}")
                });
            } else {
                while (frac.len() as i64) < (-pos - 1) * 4 {
                    frac.push_str("0000");
                }
                frac.push_str(&format!("{d:04}"));
            }
        }
        // Zero groups between the last digit and the decimal point.
        let last = i64::from(weight) - ndigits as i64 + 1;
        if last > 0 && !int.is_empty() {
            int.push_str(&"0000".repeat(last as usize));
        }
        if int.is_empty() {
            int.push('0');
        }
        frac.truncate(dscale as usize);
        while frac.len() < dscale as usize {
            frac.push('0');
        }
        let sign = if sign == 0x4000 { "-" } else { "" };
        Ok(Numeric(if frac.is_empty() {
            format!("{sign}{int}")
        } else {
            format!("{sign}{int}.{frac}")
        }))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

#[test]
fn scram_auth() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        let rows = client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(simple_rows(&rows), vec![vec![Some("1".to_owned())]]);
        for wrong in ["not-the-query-token-0123456789", PUSH_TOKEN] {
            let err = match server.connect_as(wrong).await {
                Ok(_) => panic!("{wrong} was accepted"),
                Err(e) => e,
            };
            let text = format!("{err} {err:?} {:?}", err.source());
            assert!(!text.contains(TOKEN), "{text}");
            assert!(!text.contains(PUSH_TOKEN), "{text}");
            assert_eq!(sqlstate(&err), "28P01", "{text}");
        }
    });
    // Only SCRAM-SHA-256: libpq refuses any other method with this
    // require_auth.
    let out = server.psql("SELECT 1");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "1");
}

#[test]
fn simple_and_extended_queries() {
    let server = Server::start(query_cfg());
    let expected = rows(&server.engine, "SELECT id, name FROM src.t ORDER BY id");
    assert_eq!(expected.len(), 3);
    server.rt.block_on(async {
        let client = server.connect().await;
        let rows = client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(simple_rows(&rows), vec![vec![Some("1".to_owned())]]);

        // Parameters, typed by the cast and by the client.
        let r = client
            .query_one("SELECT $1::BIGINT + 1", &[&1i64])
            .await
            .unwrap();
        assert_eq!(r.get::<_, i64>(0), 2);
        let st = client
            .prepare_typed(
                "SELECT $1 || '!' AS s, $2 + 1 AS n",
                &[Type::TEXT, Type::INT4],
            )
            .await
            .unwrap();
        let r = client.query_one(&st, &[&"it's", &41i32]).await.unwrap();
        assert_eq!(r.get::<_, String>(0), "it's!");
        assert_eq!(r.get::<_, i64>(1), 42);
        let r = client
            .query_one("SELECT $1::VARCHAR IS NULL", &[&None::<String>])
            .await
            .unwrap();
        assert!(r.get::<_, bool>(0));

        // Source rows, extended (binary) and simple (text).
        let got: Vec<Vec<String>> = client
            .query("SELECT id, name FROM src.t ORDER BY id", &[])
            .await
            .unwrap()
            .iter()
            .map(|r| vec![r.get::<_, i64>(0).to_string(), r.get::<_, String>(1)])
            .collect();
        assert_eq!(got, expected);
        let rows = client
            .simple_query("SELECT id, name FROM src.t ORDER BY id;")
            .await
            .unwrap();
        let got: Vec<Vec<String>> = simple_rows(&rows)
            .into_iter()
            .map(|r| r.into_iter().map(Option::unwrap).collect())
            .collect();
        assert_eq!(got, expected);

        // Several statements in one simple query.
        let rows = client
            .simple_query("BEGIN; SELECT 1; SELECT 'a;b' AS s; COMMIT")
            .await
            .unwrap();
        assert_eq!(
            simple_rows(&rows),
            vec![vec![Some("1".to_owned())], vec![Some("a;b".to_owned())]]
        );
        let r = client.query_one("SELECT version()", &[]).await.unwrap();
        assert_eq!(r.get::<_, String>(0), "PostgreSQL 16.0 (Herdlake)");
    });
}

#[test]
fn types_round_trip() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        let sql = "SELECT 1::TINYINT AS i1, 2::SMALLINT AS i2, 3::INTEGER AS i4, \
                   -4::BIGINT AS i8, 5::UINTEGER AS u4, \
                   1.5::DOUBLE AS f8, 0.1::FLOAT AS f4, 'NaN'::DOUBLE AS nan, \
                   12.34::DECIMAL(10,2) AS d, -0.001::DECIMAL(10,3) AS dn, \
                   123456789012345678901234567890::HUGEINT AS huge, 0::DECIMAL(5,2) AS dz, \
                   'héllo'::VARCHAR AS s, '\\xAB\\x00'::BLOB AS b, true AS bo, \
                   DATE '2024-01-02' AS da, TIMESTAMP '2024-01-02 03:04:05.123456' AS ts, \
                   TIMESTAMPTZ '2024-01-02 03:04:05+02' AS tz, INTERVAL '1 day' AS iv, \
                   [1, 2] AS l, NULL::BIGINT AS n8, NULL::VARCHAR AS ns, NULL AS nn";
        let r = client.query_one(sql, &[]).await.unwrap();
        let types: Vec<&Type> = r.columns().iter().map(|c| c.type_()).collect();
        let want = [
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::INT8,
            Type::FLOAT8,
            Type::FLOAT8,
            Type::FLOAT8,
            Type::NUMERIC,
            Type::NUMERIC,
            Type::NUMERIC,
            Type::NUMERIC,
            Type::TEXT,
            Type::BYTEA,
            Type::BOOL,
            Type::DATE,
            Type::TIMESTAMP,
            Type::TIMESTAMPTZ,
            Type::TEXT,
            Type::TEXT,
            Type::INT8,
            Type::TEXT,
            Type::TEXT,
        ];
        assert_eq!(types, want.iter().collect::<Vec<_>>());
        assert_eq!(r.get::<_, i64>("i1"), 1);
        assert_eq!(r.get::<_, i64>("i2"), 2);
        assert_eq!(r.get::<_, i64>("i4"), 3);
        assert_eq!(r.get::<_, i64>("i8"), -4);
        assert_eq!(r.get::<_, i64>("u4"), 5);
        assert_eq!(r.get::<_, f64>("f8"), 1.5);
        assert_eq!(r.get::<_, f64>("f4"), 0.1);
        assert!(r.get::<_, f64>("nan").is_nan());
        assert_eq!(r.get::<_, Numeric>("d").0, "12.34");
        assert_eq!(r.get::<_, Numeric>("dn").0, "-0.001");
        assert_eq!(
            r.get::<_, Numeric>("huge").0,
            "123456789012345678901234567890"
        );
        assert_eq!(r.get::<_, Numeric>("dz").0, "0.00");
        assert_eq!(r.get::<_, String>("s"), "héllo");
        assert_eq!(r.get::<_, Vec<u8>>("b"), vec![0xAB, 0x00]);
        assert!(r.get::<_, bool>("bo"));
        assert_eq!(
            r.get::<_, NaiveDate>("da"),
            NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()
        );
        assert_eq!(
            r.get::<_, NaiveDateTime>("ts"),
            NaiveDate::from_ymd_opt(2024, 1, 2)
                .unwrap()
                .and_hms_micro_opt(3, 4, 5, 123_456)
                .unwrap()
        );
        assert_eq!(
            r.get::<_, DateTime<Utc>>("tz"),
            "2024-01-02T01:04:05Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(r.get::<_, String>("iv"), "1 day");
        assert_eq!(r.get::<_, String>("l"), "[1, 2]");
        assert_eq!(r.get::<_, Option<i64>>("n8"), None);
        assert_eq!(r.get::<_, Option<String>>("ns"), None);
        assert_eq!(r.get::<_, Option<String>>("nn"), None);

        // The same values in the text format.
        let rows = client.simple_query(sql).await.unwrap();
        let text = simple_rows(&rows).remove(0);
        let text: Vec<Option<&str>> = text.iter().map(Option::as_deref).collect();
        assert_eq!(
            text,
            [
                Some("1"),
                Some("2"),
                Some("3"),
                Some("-4"),
                Some("5"),
                Some("1.5"),
                Some("0.1"),
                Some("NaN"),
                Some("12.34"),
                Some("-0.001"),
                Some("123456789012345678901234567890"),
                Some("0.00"),
                Some("héllo"),
                Some("\\xab00"),
                Some("t"),
                Some("2024-01-02"),
                Some("2024-01-02 03:04:05.123456"),
                Some("2024-01-02 01:04:05+00"),
                Some("1 day"),
                Some("[1, 2]"),
                None,
                None,
                None,
            ]
        );

        // Parameters of each type, sent in the binary format.
        let r = client
            .query_one(
                "SELECT $1::BIGINT, $2::DOUBLE, $3::BOOLEAN, $4::VARCHAR, $5::BLOB, \
                 $6::DATE, $7::TIMESTAMP, $8::TIMESTAMPTZ",
                &[
                    &7i64,
                    &2.5f64,
                    &false,
                    &"x'y",
                    &vec![1u8, 2, 0x27],
                    &NaiveDate::from_ymd_opt(2020, 2, 29).unwrap(),
                    &NaiveDate::from_ymd_opt(2020, 2, 29)
                        .unwrap()
                        .and_hms_micro_opt(23, 59, 59, 5)
                        .unwrap(),
                    &"2020-02-29T23:00:00Z".parse::<DateTime<Utc>>().unwrap(),
                ],
            )
            .await
            .unwrap();
        assert_eq!(r.get::<_, i64>(0), 7);
        assert_eq!(r.get::<_, f64>(1), 2.5);
        assert!(!r.get::<_, bool>(2));
        assert_eq!(r.get::<_, String>(3), "x'y");
        assert_eq!(r.get::<_, Vec<u8>>(4), vec![1, 2, 0x27]);
        assert_eq!(
            r.get::<_, NaiveDate>(5),
            NaiveDate::from_ymd_opt(2020, 2, 29).unwrap()
        );
        assert_eq!(
            r.get::<_, NaiveDateTime>(6),
            NaiveDate::from_ymd_opt(2020, 2, 29)
                .unwrap()
                .and_hms_micro_opt(23, 59, 59, 5)
                .unwrap()
        );
        assert_eq!(
            r.get::<_, DateTime<Utc>>(7),
            "2020-02-29T23:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
    });
}

#[test]
fn session_statements_succeed() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        for sql in [
            "SET application_name = 'x'",
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "DISCARD ALL",
            "RESET ALL",
            "START TRANSACTION READ ONLY",
            "ROLLBACK",
            "DEALLOCATE ALL",
            "CLOSE ALL",
            "UNLISTEN *",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        ] {
            client
                .simple_query(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            client
                .execute(sql, &[])
                .await
                .unwrap_or_else(|e| panic!("{sql} (extended): {e}"));
        }
        let show = |name: &'static str| {
            let client = &client;
            async move {
                let rows = client.simple_query(&format!("SHOW {name}")).await.unwrap();
                let simple = simple_rows(&rows).remove(0).remove(0).unwrap();
                let extended: String = client
                    .query_one(&format!("SHOW {name}"), &[])
                    .await
                    .unwrap()
                    .get(0);
                assert_eq!(simple, extended, "{name}");
                simple
            }
        };
        assert_eq!(show("server_version").await, "16.0");
        assert_eq!(show("TimeZone").await, "UTC");
        assert_eq!(show("timezone").await, "UTC");
        assert_eq!(show("server_encoding").await, "UTF8");
        assert_eq!(show("client_encoding").await, "UTF8");
        assert_eq!(show("DateStyle").await, "ISO, MDY");
        assert_eq!(show("standard_conforming_strings").await, "on");
        assert_eq!(show("transaction_isolation").await, "read committed");
        assert_eq!(show("integer_datetimes").await, "on");
        assert_eq!(show("max_identifier_length").await, "63");
        assert_eq!(show("search_path").await, "\"$user\", public");
        assert_eq!(show("no_such_setting").await, "");

        // A transaction as a client library runs it.
        let mut client = client;
        let tx = client.transaction().await.unwrap();
        let r = tx
            .query_one("SELECT count(*) FROM src.t", &[])
            .await
            .unwrap();
        assert_eq!(r.get::<_, i64>(0), 3);
        tx.commit().await.unwrap();
        let r = client.query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
    });
}

#[test]
fn rejected_sql_is_an_error_not_a_disconnect() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        let bad = "SELECT * FROM read_csv('/etc/passwd')";
        let err = client.simple_query(bad).await.unwrap_err();
        assert!(sqlstate(&err).starts_with("42"), "{err:?}");
        let rows = client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(simple_rows(&rows), vec![vec![Some("1".to_owned())]]);
        let err = client.query(bad, &[]).await.unwrap_err();
        assert!(sqlstate(&err).starts_with("42"), "{err:?}");
        let err = client
            .query("SELECT no_such_column FROM src.t", &[])
            .await
            .unwrap_err();
        assert!(!sqlstate(&err).starts_with("no db"), "{err:?}");
        let r = client.query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
        assert!(!client.is_closed());
    });
}

#[test]
fn row_limit_reports_error() {
    let server = Server::start(QuerySection {
        max_rows: 10,
        ..query_cfg()
    });
    server.rt.block_on(async {
        let client = server.connect().await;
        let stream = client
            .query_raw("SELECT * FROM range(100)", std::iter::empty::<i64>())
            .await
            .unwrap();
        pin_mut!(stream);
        let mut got = Vec::new();
        let err = loop {
            match stream.next().await {
                Some(Ok(r)) => got.push(r.get::<_, i64>(0)),
                Some(Err(e)) => break e,
                None => panic!("no error after {} rows", got.len()),
            }
        };
        assert_eq!(got, (0..10).collect::<Vec<i64>>());
        assert_eq!(sqlstate(&err), "54000", "{err:?}");
        let message = err.as_db_error().map(|d| d.message().to_owned());
        assert_eq!(message.as_deref(), Some("result exceeds query.max_rows"));

        let err = client
            .simple_query("SELECT * FROM range(100)")
            .await
            .unwrap_err();
        assert_eq!(sqlstate(&err), "54000", "{err:?}");
        // Exactly max_rows rows is no error.
        let rows = client.query("SELECT * FROM range(10)", &[]).await.unwrap();
        assert_eq!(rows.len(), 10);
    });
}

#[test]
fn busy_is_53300() {
    let server = Server::start(QuerySection {
        max_concurrency: 1,
        ..query_cfg()
    });
    server.rt.block_on(async {
        let slow = server.connect().await;
        let other = server.connect().await;
        let cancel = slow.cancel_token();
        let running = tokio::spawn(async move { slow.simple_query(SLOW).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let err = other.simple_query("SELECT 1").await.unwrap_err();
        assert_eq!(sqlstate(&err), "53300", "{err:?}");
        cancel.cancel_query(NoTls).await.unwrap();
        let err = running.await.unwrap().unwrap_err();
        assert_eq!(sqlstate(&err), "57014", "{err:?}");
        // The slot is free again.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match other.simple_query("SELECT 1").await {
                Ok(_) => break,
                Err(e) if sqlstate(&e) == "53300" && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("{e:?}"),
            }
        }
    });
}

#[test]
fn cancel_request() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = Arc::new(server.connect().await);
        let cancel = client.cancel_token();
        let c = client.clone();
        let start = Instant::now();
        let running = tokio::spawn(async move { c.query(SLOW, &[]).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel.cancel_query(NoTls).await.unwrap();
        let err = running.await.unwrap().unwrap_err();
        assert_eq!(sqlstate(&err), "57014", "{err:?}");
        assert!(start.elapsed() < Duration::from_secs(10));
        let r = client.query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
        // The same on the simple protocol.
        let c = client.clone();
        let running = tokio::spawn(async move { c.simple_query(SLOW).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel.cancel_query(NoTls).await.unwrap();
        let err = running.await.unwrap().unwrap_err();
        assert_eq!(sqlstate(&err), "57014", "{err:?}");
        let rows = client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(simple_rows(&rows), vec![vec![Some("1".to_owned())]]);
    });
}

#[test]
fn psql_runs_query() {
    let server = Server::start(query_cfg());
    let out = server.psql("SELECT count(*) FROM src.t");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "3");

    let out = server.psql("\\dt src.*");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.lines().any(|l| l.starts_with("src|t|")), "{stdout}");

    let out = server.psql("\\d src.t");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.lines().any(|l| l.starts_with("name|")), "{stdout}");

    let out = server.psql("\\dn");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.lines().any(|l| l == "src|herdlake"), "{stdout}");
}

#[test]
fn too_many_parameters_are_refused() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        // usize::MAX, more digits than usize holds, then 10^9: each is one
        // Parse, refused before anything is sized by it.
        for sql in [
            "SELECT $18446744073709551615",
            "SELECT $99999999999999999999999999",
            "SELECT $1000000000",
            "SELECT $65536",
        ] {
            let err = client.prepare(sql).await.unwrap_err();
            assert_eq!(sqlstate(&err), "54023", "{sql}: {err:?}");
        }
        // The limit itself is allowed.
        let st = client.prepare("SELECT $65535::BIGINT").await.unwrap();
        assert_eq!(st.params().len(), 65535);
        let r = client.query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
    });
}

#[test]
fn parameter_zero_is_an_error() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        for sql in ["SELECT $0", "SELECT $0::BIGINT, $1::BIGINT"] {
            let err = client.prepare(sql).await.unwrap_err();
            assert!(err.as_db_error().is_some(), "{sql}: {err:?}");
        }
        assert!(!client.is_closed());
        let r = client.query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
    });
}

#[test]
fn connections_are_capped() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let mut clients = Vec::new();
        for _ in 0..MAX_CONNECTIONS {
            clients.push(server.connect().await);
        }
        let err = match server.connect_as(TOKEN).await {
            Ok(_) => panic!("connection {} was accepted", MAX_CONNECTIONS + 1),
            Err(e) => e,
        };
        assert_eq!(sqlstate(&err), "53300", "{err:?}");
        // The connections in use keep working.
        let r = clients[0].query_one("SELECT 1::BIGINT", &[]).await.unwrap();
        assert_eq!(r.get::<_, i64>(0), 1);
        // A cancel request still gets through on a full server.
        let busy = clients.pop().unwrap();
        let cancel = busy.cancel_token();
        let running = tokio::spawn(async move { busy.simple_query(SLOW).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel.cancel_query(NoTls).await.unwrap();
        let err = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("the cancel request was lost")
            .unwrap()
            .unwrap_err();
        assert_eq!(sqlstate(&err), "57014", "{err:?}");
        // A closed one frees its place.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match server.connect_as(TOKEN).await {
                Ok(c) => {
                    c.simple_query("SELECT 1").await.unwrap();
                    break;
                }
                Err(e) if sqlstate(&e) == "53300" && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("{e:?}"),
            }
        }
    });
}

#[test]
fn silent_connections_are_closed_after_the_startup_timeout() {
    use tokio::io::AsyncReadExt;
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let mut socket = tokio::net::TcpStream::connect(server.addr).await.unwrap();
        let start = Instant::now();
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(30), socket.read(&mut buf))
            .await
            .expect("the server kept a silent connection for 30 s")
            .unwrap_or(0);
        assert_eq!(n, 0);
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(9) && took < Duration::from_secs(15),
            "{took:?}"
        );
    });
}

/// The startup timeout ends only connections that never authenticate: an
/// authenticated session idle past it still runs queries.
#[test]
fn authenticated_sessions_outlive_the_startup_timeout() {
    let server = Server::start(query_cfg());
    server.rt.block_on(async {
        let client = server.connect().await;
        tokio::time::sleep(Duration::from_secs(11)).await;
        let rows = client.simple_query("SELECT 1").await.expect("SELECT 1");
        assert_eq!(simple_rows(&rows), vec![vec![Some("1".to_owned())]]);
        assert!(!client.is_closed());
    });
}

#[test]
fn shutdown_cancels_running_queries() {
    let mut server = Server::start(query_cfg());
    let stop = server.stop.take().unwrap();
    server.rt.block_on(async {
        let client = server.connect().await;
        let running = tokio::spawn(async move { client.simple_query(SLOW).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let start = Instant::now();
        stop.send(()).unwrap();
        let out = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("the query ended")
            .unwrap();
        assert!(out.is_err());
        assert!(start.elapsed() < Duration::from_secs(10));
        // Nobody listens any more.
        assert!(server.connect_as(TOKEN).await.is_err());
    });
}
