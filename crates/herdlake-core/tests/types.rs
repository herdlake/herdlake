use herdlake_core::{Cell, LakeType, Value, convert, declared_type, inferred_type, mismatch_json};

#[test]
fn declared_types_follow_sqlite_affinity() {
    assert_eq!(declared_type("UNSIGNED BIG INT"), Some(LakeType::BigInt));
    assert_eq!(declared_type("VARCHAR(20)"), Some(LakeType::Varchar));
    assert_eq!(declared_type("DOUBLE PRECISION"), Some(LakeType::Double));
    assert_eq!(declared_type("blob"), Some(LakeType::Blob));
    for ambiguous in ["", "NUMERIC", "DECIMAL(10,2)", "BOOLEAN", "DATETIME", "ANY"] {
        assert_eq!(declared_type(ambiguous), None, "{ambiguous}");
    }
}

#[test]
fn inference_looks_at_storage_classes() {
    let i = Value::Int(1);
    let r = Value::Real(1.5);
    let t = Value::Text(b"a".to_vec());
    assert_eq!(inferred_type([&i, &Value::Null, &i]), LakeType::BigInt);
    assert_eq!(inferred_type([&i, &r]), LakeType::Double);
    assert_eq!(inferred_type([&i, &t]), LakeType::Varchar);
    assert_eq!(inferred_type([&Value::Null]), LakeType::Varchar);
    assert_eq!(inferred_type([]), LakeType::Varchar);
    let b = Value::Blob(vec![1]);
    assert_eq!(inferred_type([&b, &Value::Null, &b]), LakeType::Blob);
    assert_eq!(inferred_type([&b, &i]), LakeType::Varchar);
    assert_eq!(inferred_type([&b, &t]), LakeType::Varchar);
}

#[test]
fn values_that_do_not_fit_are_refused_not_changed() {
    assert_eq!(
        convert(&Value::Int(1 << 53), LakeType::Double),
        Some(Cell::Double(9007199254740992.0))
    );
    assert_eq!(convert(&Value::Int((1 << 53) + 1), LakeType::Double), None);
    assert_eq!(convert(&Value::Int(-(1 << 53) - 1), LakeType::Double), None);
    assert_eq!(convert(&Value::Int(i64::MIN), LakeType::Double), None);
    assert_eq!(convert(&Value::Text(vec![0xff]), LakeType::Varchar), None);
    assert_eq!(
        convert(&Value::Text(b"12".to_vec()), LakeType::BigInt),
        None
    );
    assert_eq!(convert(&Value::Text(b"12".to_vec()), LakeType::Blob), None);
    assert_eq!(convert(&Value::Real(3.0), LakeType::BigInt), None);
    assert_eq!(convert(&Value::Blob(vec![1]), LakeType::Varchar), None);
    assert_eq!(
        convert(&Value::Blob(vec![1]), LakeType::Blob),
        Some(Cell::Blob(vec![1]))
    );
    assert_eq!(convert(&Value::Null, LakeType::Blob), Some(Cell::Null));
    assert_eq!(
        convert(&Value::Int(-5), LakeType::Varchar),
        Some(Cell::Text("-5".into()))
    );
    assert_eq!(
        convert(&Value::Real(0.1), LakeType::Varchar),
        Some(Cell::Text("0.1".into()))
    );
}

#[test]
fn real_text_is_shortest_round_trip() {
    let text = |r: f64| match convert(&Value::Real(r), LakeType::Varchar) {
        Some(Cell::Text(s)) => s,
        other => panic!("{other:?}"),
    };
    assert_eq!(text(1.0), "1.0");
    assert_eq!(text(-0.0), "-0.0");
    assert_eq!(text(f64::INFINITY), "Inf");
    assert_eq!(text(f64::NEG_INFINITY), "-Inf");
    for r in [0.1 + 0.2, 1e21, 5e-324, f64::MAX, 123456.789] {
        assert_eq!(text(r).parse::<f64>().unwrap(), r);
    }
}

#[test]
fn mismatch_json_uses_the_value_encoding() {
    let cells = vec![
        ("big".to_owned(), Value::Int((1 << 53) + 1)),
        ("bad\"name".to_owned(), Value::Text(vec![0xff, b'a'])),
        ("s".to_owned(), Value::Text(b"12".to_vec())),
        ("b".to_owned(), Value::Blob(vec![0, 255])),
        ("r".to_owned(), Value::Real(0.1)),
    ];
    assert_eq!(
        mismatch_json(&cells),
        r#"{"big":"i:9007199254740993","bad\"name":"x:ff61","s":"t:12","b":"b:00ff","r":"r:0.1"}"#
    );
    assert_eq!(mismatch_json(&[]), "{}");
}

#[test]
fn encode_round_trips_through_decode_row() {
    let row = vec![
        Value::Null,
        Value::Int(-7),
        Value::Real(0.1),
        Value::Real(-0.0),
        Value::Text(b"plain".to_vec()),
        Value::Text("caf\u{e9}".as_bytes().to_vec()),
        Value::Text(vec![0xff]),
        Value::Blob(vec![1, 2]),
    ];
    let json: Vec<Option<String>> = row.iter().map(herdlake_core::encode_value).collect();
    let decoded = herdlake_core::decode_row(&serde_json::to_string(&json).unwrap()).unwrap();
    assert_eq!(decoded, row);
}
