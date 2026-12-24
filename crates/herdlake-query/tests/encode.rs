//! The JSON and Arrow encodings of a result.

use duckdb::Connection;
use duckdb::arrow::record_batch::RecordBatch;
use herdlake_query::{QueryResult, to_arrow_ipc, to_json};
use serde_json::json;

fn result_of(sql: &str) -> QueryResult {
    let conn = Connection::open_in_memory().unwrap();
    let mut st = conn.prepare(sql).unwrap();
    let batches: Vec<RecordBatch> = st.query_arrow([]).unwrap().collect();
    let schema = batches[0].schema();
    QueryResult {
        schema,
        batches,
        truncated: false,
        sources: Default::default(),
        as_of: None,
    }
}

#[test]
fn json_values() {
    let r = result_of(
        "SELECT 9007199254740991::BIGINT AS big_ok, 9007199254740992::BIGINT AS big_str, \
         -9007199254740991::BIGINT AS neg_ok, -9007199254740992::BIGINT AS neg_str, \
         42::INTEGER AS i, 1.5::DOUBLE AS d, 0.1::FLOAT AS f, \
         'NaN'::DOUBLE AS nan, 'Infinity'::DOUBLE AS inf, '-Infinity'::DOUBLE AS ninf, \
         from_hex('00ff') AS b, NULL::INTEGER AS n, \
         'say \"hi\"' || chr(10) || 'line 2' AS s, true AS t, \
         DATE '2024-02-29' AS day, TIMESTAMP '2024-02-29 13:14:15.123456' AS ts, \
         TIMESTAMP '2024-02-29 13:14:15' AS ts0, \
         170141183460469231731687303715884105727::HUGEINT AS huge, 12::HUGEINT AS small_huge, \
         18446744073709551615::UBIGINT AS ubig, 12.50::DECIMAL(10,2) AS dec",
    );
    let v = to_json(&r);
    assert_eq!(v["truncated"], json!(false));
    let names: Vec<&str> = v["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    let row = &v["rows"][0];
    let col = |n: &str| row[names.iter().position(|x| *x == n).unwrap()].clone();
    let ty = |n: &str| v["columns"][names.iter().position(|x| *x == n).unwrap()]["type"].clone();

    assert_eq!(col("big_ok"), json!(9007199254740991i64));
    assert_eq!(col("big_str"), json!("9007199254740992"));
    assert_eq!(col("neg_ok"), json!(-9007199254740991i64));
    assert_eq!(col("neg_str"), json!("-9007199254740992"));
    assert_eq!(col("i"), json!(42));
    assert_eq!(col("d"), json!(1.5));
    assert_eq!(col("f"), json!(0.1));
    assert_eq!(col("nan"), json!("NaN"));
    assert_eq!(col("inf"), json!("Infinity"));
    assert_eq!(col("ninf"), json!("-Infinity"));
    assert_eq!(col("b"), json!("AP8="));
    assert_eq!(col("n"), json!(null));
    assert_eq!(col("s"), json!("say \"hi\"\nline 2"));
    assert_eq!(col("t"), json!(true));
    assert_eq!(col("day"), json!("2024-02-29"));
    assert_eq!(col("ts"), json!("2024-02-29T13:14:15.123456"));
    assert_eq!(col("ts0"), json!("2024-02-29T13:14:15"));
    assert_eq!(
        col("huge"),
        json!("170141183460469231731687303715884105727")
    );
    assert_eq!(col("small_huge"), json!(12));
    assert_eq!(col("ubig"), json!("18446744073709551615"));
    assert_eq!(col("dec"), json!("12.50"));

    assert_eq!(ty("big_ok"), json!("BIGINT"));
    assert_eq!(ty("i"), json!("INTEGER"));
    assert_eq!(ty("d"), json!("DOUBLE"));
    assert_eq!(ty("b"), json!("BLOB"));
    assert_eq!(ty("s"), json!("VARCHAR"));
    assert_eq!(ty("day"), json!("DATE"));
    assert_eq!(ty("ts"), json!("TIMESTAMP"));
    assert_eq!(ty("dec"), json!("DECIMAL(10,2)"));

    // The whole document is valid JSON text, with the escapes in place.
    let text = serde_json::to_string(&v).unwrap();
    assert!(text.contains(r#""say \"hi\"\nline 2""#), "{text}");
}

#[test]
fn json_time_zones_and_intervals() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("LOAD icu; SET TimeZone = 'UTC';")
        .unwrap();
    let mut st = conn
        .prepare(
            "SELECT TIMESTAMPTZ '2024-02-29 13:14:15.5+00' AS tz, \
             INTERVAL '1 year 2 months 3 days 04:05:06.5' AS iv, \
             INTERVAL '0 seconds' AS zero, TIME '01:02:03' AS tm, \
             (INTERVAL '1 year 2 months 3 days 04:05:06.5')::VARCHAR AS iv_text, \
             INTERVAL '-1 month -00:00:01.000001' AS neg, \
             (INTERVAL '-1 month -00:00:01.000001')::VARCHAR AS neg_text",
        )
        .unwrap();
    let batches: Vec<RecordBatch> = st.query_arrow([]).unwrap().collect();
    let r = QueryResult {
        schema: batches[0].schema(),
        batches,
        truncated: true,
        sources: Default::default(),
        as_of: None,
    };
    let v = to_json(&r);
    assert_eq!(v["truncated"], json!(true));
    assert_eq!(v["rows"][0][0], json!("2024-02-29T13:14:15.500+00:00"));
    assert_eq!(v["columns"][0]["type"], json!("TIMESTAMP WITH TIME ZONE"));
    assert_eq!(v["rows"][0][1], json!("1 year 2 months 3 days 04:05:06.5"));
    assert_eq!(v["rows"][0][2], json!("00:00:00"));
    assert_eq!(v["rows"][0][3], json!("01:02:03"));
    // The same text as DuckDB's own cast.
    assert_eq!(v["rows"][0][1], v["rows"][0][4]);
    assert_eq!(v["rows"][0][5], v["rows"][0][6]);
}

#[test]
fn json_of_many_batches_and_no_rows() {
    let r = result_of("SELECT range AS x FROM range(5000)");
    assert!(r.batches.len() > 1, "expected several batches");
    let v = to_json(&r);
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5000);
    assert_eq!(rows[4999], json!([4999]));

    let conn = Connection::open_in_memory().unwrap();
    let mut st = conn.prepare("SELECT 1 AS x WHERE false").unwrap();
    let arrow = st.query_arrow([]).unwrap();
    let schema = arrow.get_schema();
    let r = QueryResult {
        schema,
        batches: arrow.collect(),
        truncated: false,
        sources: Default::default(),
        as_of: None,
    };
    let v = to_json(&r);
    assert_eq!(v["columns"], json!([{"name": "x", "type": "INTEGER"}]));
    assert_eq!(v["rows"], json!([]));
}

#[test]
fn arrow_round_trip() {
    let r = result_of(
        "SELECT range AS id, 'v' || range AS v, CASE WHEN range % 3 = 0 THEN NULL ELSE range * 1.5 END AS d, \
         from_hex('00ff') AS b, DATE '2024-01-01' + range::INTEGER AS day \
         FROM range(3000)",
    );
    let bytes = to_arrow_ipc(&r);
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    assert_eq!(reader.schema(), r.schema);
    let back: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    assert_eq!(back, r.batches);

    // An empty result still carries its schema.
    let empty = QueryResult {
        schema: r.schema.clone(),
        batches: Vec::new(),
        truncated: false,
        sources: Default::default(),
        as_of: None,
    };
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(to_arrow_ipc(&empty)), None)
            .unwrap();
    assert_eq!(reader.schema(), r.schema);
    assert_eq!(reader.count(), 0);
}

#[test]
fn as_of_is_the_oldest_source_and_null_once_one_is() {
    use chrono::{TimeZone, Utc};
    use herdlake_query::AsOf;
    let t = |s: i64| Some(Utc.timestamp_opt(s, 5_000_000).unwrap());
    let both = AsOf::new([("a".to_owned(), t(20)), ("b".to_owned(), t(10))].into());
    assert_eq!(both.overall, t(10));
    let unread = AsOf::new([("a".to_owned(), t(20)), ("b".to_owned(), None)].into());
    assert_eq!(unread.overall, None);
    assert_eq!(AsOf::new(Default::default()).overall, None);

    let mut r = result_of("SELECT 1 AS x");
    assert!(to_json(&r).get("as_of").is_none());
    r.as_of = Some(unread);
    assert_eq!(
        to_json(&r)["as_of"],
        json!({"overall": null, "sources": {"a": "1970-01-01T00:00:20.005Z", "b": null}})
    );
}
