use herdlake_core::{INTERNAL_COLUMNS, lake_column, lake_table, log_table};
use std::collections::HashMap;

#[test]
fn user_names_never_collide_with_herdlake_names() {
    assert_eq!(lake_table("orders"), "orders");
    assert_eq!(log_table("orders"), "orders_changes");
    assert_eq!(lake_table("orders_changes"), "orders_changes_");
    assert_eq!(lake_table("Orders_CHANGES"), "Orders_CHANGES_");
    assert_eq!(lake_table("orders_changes_"), "orders_changes__");
    assert_eq!(lake_column("_hl_seq"), "_hl__hl_seq");
    assert_eq!(lake_column("_HL_seq"), "_hl__HL_seq");
    assert_eq!(lake_column("name"), "name");
}

#[test]
fn names_are_collision_free_over_random_names() {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let random_case = |s: &str, bits: u64| -> String {
        s.chars()
            .enumerate()
            .map(|(i, c)| {
                if bits >> (i % 64) & 1 == 1 {
                    c.to_ascii_uppercase()
                } else {
                    c
                }
            })
            .collect()
    };
    let alphabet = ['a', '_', 'h', 'l', 'c', 's', 'C', 'H'];
    let mut names = Vec::new();
    for _ in 0..10_000 {
        let len = (next() % 6) as usize;
        let mut n: String = (0..len).map(|_| alphabet[(next() % 8) as usize]).collect();
        match next() % 6 {
            0 => {}
            1 => n.push_str("_changes"),
            2 => n.push_str("_CHANGES"),
            3 => n.push_str("_Changes"),
            4 => {
                let col = INTERNAL_COLUMNS[(next() % 7) as usize];
                n.push_str(&random_case(col, next()));
            }
            _ => {
                let col = INTERNAL_COLUMNS[(next() % 7) as usize];
                n.push_str(&random_case(&col[4..], next()));
                n.insert_str(0, &random_case("_hl_", next()));
            }
        }
        n.push_str(&"_".repeat((next() % 3) as usize));
        names.push(n);
    }
    for n in [
        "orders",
        "orders_changes",
        "orders_changes_",
        "x_CHANGES__",
        "_hl_",
        "_hl_seq",
    ] {
        names.push(n.to_owned());
    }
    names.sort();
    names.dedup();

    let internal: Vec<String> = INTERNAL_COLUMNS
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    // lowercase lake name -> lowercase source name that produced it
    let mut tables: HashMap<String, (String, bool)> = HashMap::new();
    let mut cols: HashMap<String, String> = HashMap::new();
    for n in &names {
        let lower = n.to_ascii_lowercase();
        for (name, is_log) in [(lake_table(n), false), (log_table(n), true)] {
            let key = name.to_ascii_lowercase();
            if let Some((prev, prev_log)) = tables.insert(key, (lower.clone(), is_log)) {
                assert!(
                    prev == lower && prev_log == is_log,
                    "collision {prev} vs {n} ({name})"
                );
            }
        }
        let c = lake_column(n);
        assert!(!internal.contains(&c.to_ascii_lowercase()), "{n} -> {c}");
        if let Some(prev) = cols.insert(c.to_ascii_lowercase(), lower.clone()) {
            assert_eq!(prev, lower, "column collision {prev} vs {n}");
        }
    }
}
