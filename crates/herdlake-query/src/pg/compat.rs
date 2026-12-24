//! What the protocol layer answers itself, and the text handling of the SQL
//! clients send: splitting a simple query into statements, finding and
//! filling in `$n` parameters, and rewrites of client queries DuckDB does
//! not take as they are.
//!
//! Session statements (`SET`, `BEGIN`, `DISCARD ALL`, ...) succeed without
//! reaching DuckDB: users must not change engine settings, and the engine
//! has no session or transaction state to keep. `SHOW` answers from a fixed
//! table, the same values the server reports at startup.

use std::ops::Range;

/// What the server reports at startup and answers to `SHOW`.
pub(crate) const PARAMETERS: &[(&str, &str)] = &[
    ("server_version", "16.0"),
    ("server_encoding", "UTF8"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("TimeZone", "UTC"),
    ("standard_conforming_strings", "on"),
    ("transaction_isolation", "read committed"),
    ("integer_datetimes", "on"),
    ("max_identifier_length", "63"),
    ("search_path", "\"$user\", public"),
];

/// The answer to `SELECT version()`.
pub(crate) const VERSION: &str = "PostgreSQL 16.0 (Herdlake)";

/// One statement as the server handles it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Statement {
    /// Succeeds with this command tag and changes nothing.
    Session { tag: String, txn: Txn },
    /// `SHOW <name>`: the column name and the value.
    Show { name: String, value: String },
    /// `SELECT version()`.
    Version,
    /// Everything else, after the rewrites, for the query engine.
    Query(String),
}

/// What a session statement means for the transaction status the client
/// sees.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Txn {
    None,
    Start,
    End,
}

/// Rewrites of client queries, applied to the SQL text outside literals
/// and comments, in order. Each names the client it comes from and has a
/// test.
struct Rewrite {
    from: &'static str,
    to: &'static str,
    /// The client that sends it.
    #[allow(dead_code)]
    source: &'static str,
}

const REWRITES: &[Rewrite] = &[
    // psql \dt, \d and other describe commands match names with an
    // operator from pg_catalog; DuckDB has `~` itself (a full match, the
    // same here: psql anchors its patterns with ^...$).
    Rewrite {
        from: "OPERATOR(pg_catalog.~)",
        to: "~",
        source: "psql \\dt, \\d",
    },
    // psql \\dt, \\dn, \\l: DuckDB has no pg_get_userbyid; every object
    // belongs to the one query user. `left('', x)` is '' (NULL for a NULL
    // owner) and keeps the argument and its closing parenthesis valid.
    Rewrite {
        from: "pg_catalog.pg_get_userbyid(",
        to: "'herdlake' || left('', ",
        source: "psql \\dt, \\dn, \\l",
    },
    // psql \\dt lists tables; the source tables are views here, so it
    // lists views too (shown with type view).
    Rewrite {
        from: "c.relkind IN ('r','p','t','s','')",
        to: "c.relkind IN ('r','p','t','s','','v')",
        source: "psql \\dt",
    },
    // psql \\d: DuckDB's pg_class has no relforcerowsecurity and no
    // regtype.
    Rewrite {
        from: "c.relforcerowsecurity,",
        to: "false,",
        source: "psql \\d",
    },
    Rewrite {
        from: "c.reloftype::pg_catalog.regtype::pg_catalog.text",
        to: "CAST(c.reloftype AS VARCHAR)",
        source: "psql \\d",
    },
    // psql \\d: DuckDB's pg_get_expr takes two arguments.
    Rewrite {
        from: "pg_catalog.pg_get_expr(d.adbin, d.adrelid, true)",
        to: "pg_catalog.pg_get_expr(d.adbin, d.adrelid)",
        source: "psql \\d",
    },
    // psql: DuckDB has no collation named pg_catalog.default.
    Rewrite {
        from: " COLLATE pg_catalog.default",
        to: "",
        source: "psql \\dt, \\d",
    },
    // Metabase sync (table privileges): DuckDB has no pg_matviews and
    // there are no materialized views; the branch becomes an empty one.
    Rewrite {
        from: "select schemaname, matviewname as objectname from pg_catalog.pg_matviews",
        to: "select schemaname, viewname as objectname from pg_catalog.pg_views where false",
        source: "Metabase sync",
    },
    // Metabase sync (table list): no pg_stat_user_tables (row estimates)
    // in DuckDB; an empty one leaves the estimate NULL, as Postgres does
    // for a table it has not analyzed.
    Rewrite {
        from: "LEFT JOIN \"pg_stat_user_tables\" AS \"stat\"",
        to: "LEFT JOIN (SELECT CAST(NULL AS VARCHAR) AS schemaname, \
             CAST(NULL AS VARCHAR) AS relname, CAST(NULL AS BIGINT) AS n_live_tup \
             WHERE false) AS \"stat\"",
        source: "Metabase sync",
    },
    // Metabase sync (table list): DuckDB has no regclass; 1259 is the oid
    // of pg_class in Postgres. DuckDB's pg_description is empty anyway.
    Rewrite {
        from: "= 'pg_class'::regclass",
        to: "= 1259",
        source: "Metabase sync",
    },
    // Metabase sync (fields): information_schema.columns in DuckDB lists
    // the lake's internal tables of the same names too (the lake catalog),
    // and has no udt_name, so every column came twice and untyped. The
    // same columns from pg_catalog cover the query views only, with
    // Postgres type names.
    Rewrite {
        from: "FROM \"information_schema\".\"columns\" AS \"c\"",
        to: "FROM (SELECT n.nspname AS table_schema, c.relname AS table_name, \
             a.attname AS column_name, a.attnum AS ordinal_position, \
             'pg_catalog' AS udt_schema, t.typname AS udt_name, \
             CAST(NULL AS VARCHAR) AS column_default, \
             CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable, \
             'NO' AS is_identity, 'NEVER' AS is_generated \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
             JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             WHERE a.attnum > 0) AS \"c\"",
        source: "Metabase sync",
    },
    // Metabase sync (fields): Postgres format() takes %s; DuckDB's format()
    // takes {} and its printf() takes %s.
    Rewrite {
        from: "FORMAT('%s', ",
        to: "printf('%s', ",
        source: "Metabase sync",
    },
    Rewrite {
        from: "FORMAT('\"%s\".\"%s\"', ",
        to: "printf('\"%s\".\"%s\"', ",
        source: "Metabase sync",
    },
    // pgjdbc getSchemas (Metabase sync): schemas starting with `_` are
    // internal (the buffer copies) and cannot be queried; leave them out.
    Rewrite {
        from: "FROM pg_catalog.pg_namespace  WHERE nspname <> 'pg_toast' AND",
        to: "FROM pg_catalog.pg_namespace  WHERE nspname <> 'pg_toast' \
             AND left(nspname, 1) <> '_' AND",
        source: "pgjdbc getSchemas (Metabase sync)",
    },
];

/// Kinds of the pieces of SQL text.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    Code,
    /// A string literal, quoted identifier or dollar-quoted string.
    Quoted,
    Comment,
    /// `$n`, 1-based.
    Param(usize),
}

fn is_ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// The end of a quoted run that starts at `start` with `quote`.
fn quoted_end(b: &[u8], start: usize, quote: u8, backslash: bool) -> usize {
    let mut j = start + 1;
    while j < b.len() {
        if backslash && b[j] == b'\\' {
            j += 2;
            continue;
        }
        if b[j] == quote {
            if b.get(j + 1) == Some(&quote) {
                j += 2;
                continue;
            }
            return j + 1;
        }
        j += 1;
    }
    b.len()
}

/// Splits SQL text into code, quoted runs, comments and parameters. Only
/// ASCII bytes are significant, so every range is on a char boundary.
pub(crate) fn scan(sql: &str) -> Vec<(Kind, Range<usize>)> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let (mut i, mut code) = (0, 0);
    while i < b.len() {
        let next = b.get(i + 1).copied();
        let after_ident = i > 0 && is_ident(b[i - 1]);
        let piece = match b[i] {
            b'\'' => {
                // E'...' strings take backslash escapes.
                let escapes =
                    i > 0 && matches!(b[i - 1], b'e' | b'E') && (i < 2 || !is_ident(b[i - 2]));
                Some((Kind::Quoted, quoted_end(b, i, b'\'', escapes)))
            }
            b'"' => Some((Kind::Quoted, quoted_end(b, i, b'"', false))),
            b'-' if next == Some(b'-') => {
                let end = b[i..]
                    .iter()
                    .position(|&c| c == b'\n')
                    .map_or(b.len(), |p| i + p);
                Some((Kind::Comment, end))
            }
            b'/' if next == Some(b'*') => {
                let end = sql[i + 2..].find("*/").map_or(b.len(), |p| i + 2 + p + 2);
                Some((Kind::Comment, end))
            }
            b'$' if !after_ident => match next {
                Some(d) if d.is_ascii_digit() => {
                    let mut j = i + 1;
                    while j < b.len() && b[j].is_ascii_digit() {
                        j += 1;
                    }
                    // Saturating: a number too long for usize is still
                    // one (too large) parameter, never an overflow.
                    let n = b[i + 1..j].iter().fold(0usize, |n, d| {
                        n.saturating_mul(10).saturating_add(usize::from(d - b'0'))
                    });
                    Some((Kind::Param(n), j))
                }
                _ => {
                    // A dollar-quoted string: $$...$$ or $tag$...$tag$.
                    let mut j = i + 1;
                    while j < b.len() && is_ident(b[j]) && b[j] != b'$' {
                        j += 1;
                    }
                    if j < b.len() && b[j] == b'$' {
                        let tag = &sql[i..=j];
                        let end = sql[j + 1..]
                            .find(tag)
                            .map_or(b.len(), |p| j + 1 + p + tag.len());
                        Some((Kind::Quoted, end))
                    } else {
                        None
                    }
                }
            },
            _ => None,
        };
        match piece {
            Some((kind, end)) => {
                if i > code {
                    out.push((Kind::Code, code..i));
                }
                out.push((kind, i..end));
                i = end;
                code = end;
            }
            None => i += 1,
        }
    }
    if b.len() > code {
        out.push((Kind::Code, code..b.len()));
    }
    out
}

/// The statements of a simple query, without their semicolons; statements
/// of only whitespace and comments are left out.
pub(crate) fn split(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut push = |range: Range<usize>| {
        let s = &sql[range];
        let meaningful = scan(s)
            .iter()
            .any(|(k, r)| *k != Kind::Comment && !s[r.clone()].trim().is_empty());
        if meaningful {
            out.push(s.trim().to_owned());
        }
    };
    for (kind, range) in scan(sql) {
        if kind != Kind::Code {
            continue;
        }
        for (p, c) in sql[range.clone()].char_indices() {
            if c == ';' {
                push(start..range.start + p);
                start = range.start + p + 1;
            }
        }
    }
    push(start..sql.len());
    out
}

/// The words of the code of `sql`, upper case, with quoted runs as one
/// word each (as written) and comments left out.
fn words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (kind, range) in scan(sql) {
        let s = &sql[range];
        match kind {
            Kind::Code => out.extend(
                s.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
                    .filter(|w| !w.is_empty())
                    .map(str::to_uppercase),
            ),
            Kind::Quoted => out.push(s.to_owned()),
            Kind::Param(_) => out.push(s.to_owned()),
            Kind::Comment => {}
        }
    }
    out
}

/// How the server handles one statement of a client.
pub(crate) fn classify(sql: &str) -> Statement {
    let w = words(sql);
    let first = w.first().map(String::as_str).unwrap_or("");
    let second = w.get(1).map(String::as_str).unwrap_or("");
    let session = |tag: &str, txn: Txn| Statement::Session {
        tag: tag.to_owned(),
        txn,
    };
    match first {
        "SET" => session("SET", Txn::None),
        "RESET" => session("RESET", Txn::None),
        "BEGIN" => session("BEGIN", Txn::Start),
        "START" => session("START TRANSACTION", Txn::Start),
        "COMMIT" | "END" => session("COMMIT", Txn::End),
        "ROLLBACK" | "ABORT" => session("ROLLBACK", Txn::End),
        "DISCARD" => {
            let what = match second {
                "TEMPORARY" => "TEMP",
                "" => "ALL",
                other => other,
            };
            session(&format!("DISCARD {what}"), Txn::None)
        }
        "DEALLOCATE" => {
            let all = w.iter().skip(1).any(|x| x == "ALL");
            session(if all { "DEALLOCATE ALL" } else { "DEALLOCATE" }, Txn::None)
        }
        "CLOSE" => session(
            if second == "ALL" {
                "CLOSE CURSOR ALL"
            } else {
                "CLOSE CURSOR"
            },
            Txn::None,
        ),
        "UNLISTEN" => session("UNLISTEN", Txn::None),
        "SHOW" => show(&w[1..]),
        _ if is_version(sql) => Statement::Version,
        _ => Statement::Query(rewrite(sql)),
    }
}

fn show(rest: &[String]) -> Statement {
    let joined = rest.join(" ");
    let asked = match joined.as_str() {
        "TRANSACTION ISOLATION LEVEL" => "transaction_isolation".to_owned(),
        s if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 => {
            s[1..s.len() - 1].replace("\"\"", "\"")
        }
        s => s.to_lowercase(),
    };
    match PARAMETERS
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(&asked))
    {
        Some((name, value)) => Statement::Show {
            name: (*name).to_owned(),
            value: (*value).to_owned(),
        },
        None => Statement::Show {
            name: asked,
            value: String::new(),
        },
    }
}

fn is_version(sql: &str) -> bool {
    let code: String = scan(sql)
        .into_iter()
        .filter(|(k, _)| *k == Kind::Code)
        .flat_map(|(_, r)| sql[r].chars().collect::<Vec<_>>())
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    matches!(
        code.as_str(),
        "selectversion()" | "selectpg_catalog.version()"
    )
}

/// Applies [`REWRITES`] to the code of `sql`.
fn rewrite(sql: &str) -> String {
    qualify_catalog_tables(&apply_rewrites(sql, REWRITES))
}

/// pg_catalog relations clients name without their schema.
const CATALOG_TABLES: &[&str] = &[
    "pg_attrdef",
    "pg_attribute",
    "pg_class",
    "pg_constraint",
    "pg_description",
    "pg_enum",
    "pg_index",
    "pg_namespace",
    "pg_proc",
    "pg_type",
];

/// Whether `before` ends with the keyword FROM or JOIN and whitespace.
fn after_from_or_join(before: &str) -> bool {
    let trimmed = before.trim_end();
    if trimmed.len() == before.len() {
        return false;
    }
    let start = trimmed
        .char_indices()
        .rev()
        .take_while(|(_, c)| c.is_ascii() && is_ident(*c as u8))
        .last()
        .map_or(trimmed.len(), |(i, _)| i);
    let word = &trimmed[start..];
    word.eq_ignore_ascii_case("from") || word.eq_ignore_ascii_case("join")
}

/// Metabase's sync names pg_catalog relations without their schema
/// (`FROM pg_type t`, `FROM "pg_constraint" AS "c"`, `JOIN "pg_class"`),
/// which Postgres finds through the pg_catalog it always searches first.
/// The query check requires a schema on every table, so a name from
/// [`CATALOG_TABLES`] right after FROM or JOIN, bare or quoted and not
/// qualified already, gets `pg_catalog.`. Such a name was refused before
/// this; the check still applies to the qualified one.
fn qualify_catalog_tables(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 32);
    for (kind, range) in scan(sql) {
        let followed_by_dot = sql[range.end..].starts_with('.');
        let piece = &sql[range];
        match kind {
            Kind::Quoted if piece.starts_with('"') => {
                let name = &piece[1..piece.len().saturating_sub(1).max(1)];
                if piece.len() >= 2
                    && piece.ends_with('"')
                    && !followed_by_dot
                    && CATALOG_TABLES.contains(&name)
                    && after_from_or_join(&out)
                {
                    out.push_str("pg_catalog.");
                }
                out.push_str(piece);
            }
            Kind::Code => {
                let b = piece.as_bytes();
                let mut i = 0;
                while i < b.len() {
                    let starts_word = is_ident(b[i])
                        && !b[i].is_ascii_digit()
                        && (i > 0 && !is_ident(b[i - 1]) || i == 0 && !out.ends_with('"'));
                    if !starts_word {
                        let len = piece[i..].chars().next().map_or(1, char::len_utf8);
                        out.push_str(&piece[i..i + len]);
                        i += len;
                        continue;
                    }
                    let mut j = i;
                    while j < b.len() && is_ident(b[j]) {
                        j += 1;
                    }
                    let word = &piece[i..j];
                    let qualified = out.ends_with('.') || b.get(j) == Some(&b'.');
                    if !qualified
                        && CATALOG_TABLES.iter().any(|t| t.eq_ignore_ascii_case(word))
                        && after_from_or_join(&out)
                    {
                        out.push_str("pg_catalog.");
                    }
                    out.push_str(word);
                    i = j;
                }
            }
            _ => out.push_str(piece),
        }
    }
    out
}

fn apply_rewrites(sql: &str, rules: &[Rewrite]) -> String {
    let mut sql = sql.to_owned();
    for r in rules {
        sql = replace_in_code(&sql, r.from, r.to);
    }
    sql
}

/// `sql` with each `from` that starts in code (not in a literal or a
/// comment) replaced by `to`. `from` may span literals: the rules quote
/// client queries as they are.
fn replace_in_code(sql: &str, from: &str, to: &str) -> String {
    if !sql.contains(from) {
        return sql.to_owned();
    }
    let pieces = scan(sql);
    let in_code = |at: usize| {
        pieces
            .iter()
            .any(|(k, r)| *k == Kind::Code && r.contains(&at))
    };
    let mut out = String::with_capacity(sql.len());
    let mut done = 0;
    for (at, _) in sql.match_indices(from) {
        if at < done || !in_code(at) {
            continue;
        }
        out.push_str(&sql[done..at]);
        out.push_str(to);
        done = at + from.len();
    }
    out.push_str(&sql[done..]);
    out
}

/// The number of parameters `sql` takes: its highest `$n`.
pub(crate) fn param_count(sql: &str) -> usize {
    scan(sql)
        .iter()
        .filter_map(|(k, _)| match k {
            Kind::Param(n) => Some(*n),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// The type names parameters are cast to in `sql` (`$1::BIGINT`,
/// `CAST($1 AS BIGINT)`), by parameter number, first cast wins.
pub(crate) fn param_casts(sql: &str) -> Vec<(usize, String)> {
    let pieces = scan(sql);
    let mut out: Vec<(usize, String)> = Vec::new();
    for (i, (kind, _)) in pieces.iter().enumerate() {
        let Kind::Param(n) = *kind else { continue };
        if out.iter().any(|(m, _)| *m == n) {
            continue;
        }
        let after = match pieces.get(i + 1) {
            Some((Kind::Code, r)) => &sql[r.clone()],
            _ => continue,
        };
        let before = match i.checked_sub(1).and_then(|j| pieces.get(j)) {
            Some((Kind::Code, r)) => &sql[r.clone()],
            _ => "",
        };
        let after = after.trim_start();
        let type_text = if let Some(t) = after.strip_prefix("::") {
            Some(t)
        } else {
            let b: String = before
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect::<String>()
                .to_lowercase();
            let lower = after.to_lowercase();
            (b.ends_with("cast(") && lower.starts_with("as") && {
                after[2..].starts_with(char::is_whitespace)
            })
            .then(|| &after[2..])
        };
        if let Some(t) = type_text {
            let name = type_words(t);
            if !name.is_empty() {
                out.push((n, name));
            }
        }
    }
    out
}

/// The type name at the start of `text`: lower case, words joined by one
/// space, multi-word names (`double precision`, `timestamp with time
/// zone`) whole.
fn type_words(text: &str) -> String {
    let mut words = text
        .trim_start()
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .take_while(|w| !w.is_empty())
        .map(str::to_lowercase);
    let Some(first) = words.next() else {
        return String::new();
    };
    let rest: Vec<String> = text
        .split_whitespace()
        .skip(1)
        .take(3)
        .map(|w| {
            w.trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .to_lowercase()
        })
        .collect();
    let first = first.trim_start_matches("pg_catalog.").to_owned();
    match first.as_str() {
        "double" if rest.first().map(String::as_str) == Some("precision") => {
            "double precision".to_owned()
        }
        "timestamp" | "time"
            if rest.len() >= 3 && rest[0] == "with" && rest[1] == "time" && rest[2] == "zone" =>
        {
            format!("{first} with time zone")
        }
        "character" if rest.first().map(String::as_str) == Some("varying") => {
            "character varying".to_owned()
        }
        _ => first,
    }
}

/// `sql` with every `$n` replaced by `value(n)`.
pub(crate) fn substitute(sql: &str, mut value: impl FnMut(usize) -> String) -> String {
    let mut out = String::with_capacity(sql.len());
    for (kind, range) in scan(sql) {
        match kind {
            Kind::Param(n) => out.push_str(&value(n)),
            _ => out.push_str(&sql[range]),
        }
    }
    out
}

/// `sql` as a query with the same columns and no rows, to describe the
/// result without computing it. The newlines keep a trailing line comment
/// from swallowing the closing parenthesis.
pub(crate) fn describe_query(sql: &str) -> String {
    format!("SELECT * FROM (\n{sql}\n) AS _hl_describe LIMIT 0")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_outside_quotes_and_comments() {
        assert_eq!(
            split("BEGIN; SELECT 'a;b' AS \"x;y\"; -- c;d\n SELECT $$e;f$$;; /* g; */ COMMIT;"),
            vec![
                "BEGIN",
                "SELECT 'a;b' AS \"x;y\"",
                "-- c;d\n SELECT $$e;f$$",
                "/* g; */ COMMIT"
            ]
        );
        assert!(split(" ; -- only a comment\n").is_empty());
        assert_eq!(split("SELECT E'it\\'s;'"), vec!["SELECT E'it\\'s;'"]);
    }

    #[test]
    fn session_statements() {
        let tag = |sql: &str| match classify(sql) {
            Statement::Session { tag, txn } => (tag, txn),
            other => panic!("{sql}: {other:?}"),
        };
        assert_eq!(tag("set application_name = 'x'"), ("SET".into(), Txn::None));
        assert_eq!(tag("BEGIN"), ("BEGIN".into(), Txn::Start));
        assert_eq!(
            tag("start transaction read only"),
            ("START TRANSACTION".into(), Txn::Start)
        );
        assert_eq!(tag("COMMIT"), ("COMMIT".into(), Txn::End));
        assert_eq!(tag("rollback"), ("ROLLBACK".into(), Txn::End));
        assert_eq!(tag("DISCARD ALL"), ("DISCARD ALL".into(), Txn::None));
        assert_eq!(tag("DEALLOCATE ALL"), ("DEALLOCATE ALL".into(), Txn::None));
        assert_eq!(tag("DEALLOCATE s1"), ("DEALLOCATE".into(), Txn::None));
        assert_eq!(tag("CLOSE c"), ("CLOSE CURSOR".into(), Txn::None));
        assert_eq!(tag("UNLISTEN *"), ("UNLISTEN".into(), Txn::None));
        assert_eq!(tag("RESET ALL"), ("RESET".into(), Txn::None));
        assert_eq!(tag("/* c */ SET x = 1"), ("SET".into(), Txn::None));
    }

    #[test]
    fn show_and_version() {
        let show = |sql: &str| match classify(sql) {
            Statement::Show { name, value } => (name, value),
            other => panic!("{sql}: {other:?}"),
        };
        assert_eq!(show("SHOW timezone"), ("TimeZone".into(), "UTC".into()));
        assert_eq!(
            show("show \"DateStyle\""),
            ("DateStyle".into(), "ISO, MDY".into())
        );
        assert_eq!(
            show("SHOW TRANSACTION ISOLATION LEVEL"),
            ("transaction_isolation".into(), "read committed".into())
        );
        assert_eq!(
            show("SHOW nothing_here"),
            ("nothing_here".into(), "".into())
        );
        assert_eq!(classify("select  VERSION ( )"), Statement::Version);
        assert_eq!(classify("SELECT pg_catalog.version()"), Statement::Version);
        assert!(matches!(
            classify("SELECT version() || 'x'"),
            Statement::Query(_)
        ));
        assert!(matches!(
            classify("SELECT 'SET'"),
            Statement::Query(q) if q == "SELECT 'SET'"
        ));
    }

    #[test]
    fn parameters() {
        let sql = "SELECT $1::BIGINT, '$2', $3, CAST( $2 AS double precision), \
                   $4::timestamp with time zone, a$5, $$ $6 $$";
        assert_eq!(param_count(sql), 4);
        assert_eq!(param_count("SELECT $99999999999999999999999"), usize::MAX);
        assert_eq!(param_count("SELECT $0"), 0);
        assert_eq!(
            param_casts(sql),
            vec![
                (1, "bigint".to_owned()),
                (2, "double precision".to_owned()),
                (4, "timestamp with time zone".to_owned())
            ]
        );
        assert_eq!(
            substitute(sql, |n| format!("<{n}>")),
            "SELECT <1>::BIGINT, '$2', <3>, CAST( <2> AS double precision), \
             <4>::timestamp with time zone, a$5, $$ $6 $$"
        );
    }

    #[test]
    fn rewrites_touch_code_only() {
        let rules = [Rewrite {
            from: "abc",
            to: "xyz",
            source: "test",
        }];
        assert_eq!(
            apply_rewrites("SELECT abc, 'abc', \"abc\" -- abc", &rules),
            "SELECT xyz, 'abc', \"abc\" -- abc"
        );
        let rules = [Rewrite {
            from: "x IN ('a')",
            to: "x IN ('a','b')",
            source: "test",
        }];
        assert_eq!(
            apply_rewrites("SELECT x IN ('a') -- x IN ('a')", &rules),
            "SELECT x IN ('a','b') -- x IN ('a')"
        );
    }

    /// The queries psql 19 sends for `\dt src.*`, `\d src.t` and `\dn`
    /// to a server reporting version 16 (from `psql -E`), as DuckDB runs
    /// them after the rewrites. `psql_runs_query` in tests/pg.rs runs them.
    #[test]
    fn psql_describe_queries() {
        let dt = "SELECT n.nspname as \"Schema\",\n  c.relname as \"Name\",\n  \
                  pg_catalog.pg_get_userbyid(c.relowner) as \"Owner\"\n\
                  FROM pg_catalog.pg_class c\n     \
                  LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n\
                  WHERE c.relkind IN ('r','p','t','s','')\n  \
                  AND n.nspname OPERATOR(pg_catalog.~) '^(src)$' COLLATE pg_catalog.default\n\
                  ORDER BY 1,2;";
        assert_eq!(
            rewrite(dt),
            "SELECT n.nspname as \"Schema\",\n  c.relname as \"Name\",\n  \
             'herdlake' || left('', c.relowner) as \"Owner\"\n\
             FROM pg_catalog.pg_class c\n     \
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n\
             WHERE c.relkind IN ('r','p','t','s','','v')\n  \
             AND n.nspname ~ '^(src)$'\n\
             ORDER BY 1,2;"
        );
        let general = "SELECT c.relchecks, c.relrowsecurity, c.relforcerowsecurity, \
                       false AS relhasoids, CASE WHEN c.reloftype = 0 THEN '' \
                       ELSE c.reloftype::pg_catalog.regtype::pg_catalog.text END \
                       FROM pg_catalog.pg_class c WHERE c.oid = '22770';";
        assert_eq!(
            rewrite(general),
            "SELECT c.relchecks, c.relrowsecurity, false, \
             false AS relhasoids, CASE WHEN c.reloftype = 0 THEN '' \
             ELSE CAST(c.reloftype AS VARCHAR) END \
             FROM pg_catalog.pg_class c WHERE c.oid = '22770';"
        );
        let columns = "(SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true)\n   \
                       FROM pg_catalog.pg_attrdef d)";
        assert_eq!(
            rewrite(columns),
            "(SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid)\n   \
             FROM pg_catalog.pg_attrdef d)"
        );
        let dn = "SELECT n.nspname AS \"Name\",\n  \
                  pg_catalog.pg_get_userbyid(n.nspowner) AS \"Owner\"\n\
                  FROM pg_catalog.pg_namespace n";
        assert!(rewrite(dn).contains("'herdlake' || left('', n.nspowner) AS"));
    }

    /// The table privileges query Metabase v0.66.2 sends while it syncs a
    /// Postgres database (captured from serve's debug log), shortened to
    /// its object list. DuckDB has no `pg_matviews`.
    #[test]
    fn metabase_table_privileges() {
        let sql = "with table_privileges as (\n select\n   NULL as role,\n   \
                   t.schemaname as schema,\n   t.objectname as table\n from (\n   \
                   select schemaname, tablename as objectname from pg_catalog.pg_tables\n   \
                   union\n   \
                   select schemaname, viewname as objectname from pg_catalog.pg_views\n   \
                   union\n   \
                   select schemaname, matviewname as objectname from pg_catalog.pg_matviews\n \
                   ) t\n where t.schemaname !~ '^pg_'\n)\nselect t.*\nfrom table_privileges t";
        let out = rewrite(sql);
        assert!(!out.contains("pg_matviews"), "{out}");
        assert!(out.contains(
            "select schemaname, viewname as objectname from pg_catalog.pg_views where false\n ) t"
        ));
    }

    /// The table list query Metabase v0.66.2 sends while it syncs (from
    /// serve's debug log, extended protocol with `$n` parameters).
    #[test]
    fn metabase_table_list() {
        let sql = "SELECT \"n\".\"nspname\" AS \"schema\", \"c\".\"relname\" AS \"name\", \
                   \"d\".\"description\" AS \"description\", \
                   NULLIF(\"stat\".\"n_live_tup\", $1) AS \"estimated_row_count\" \
                   FROM \"pg_catalog\".\"pg_class\" AS \"c\" \
                   INNER JOIN \"pg_catalog\".\"pg_namespace\" AS \"n\" ON \"c\".\"relnamespace\" = \"n\".\"oid\" \
                   LEFT JOIN \"pg_catalog\".\"pg_description\" AS \"d\" ON (\"c\".\"oid\" = \"d\".\"objoid\") \
                   AND (\"d\".\"objsubid\" = $2) AND (\"d\".\"classoid\" = 'pg_class'::regclass) \
                   LEFT JOIN \"pg_stat_user_tables\" AS \"stat\" ON (\"n\".\"nspname\" = \"stat\".\"schemaname\") \
                   AND (\"c\".\"relname\" = \"stat\".\"relname\")";
        let out = rewrite(sql);
        assert!(!out.contains("pg_stat_user_tables"), "{out}");
        assert!(!out.contains("regclass"), "{out}");
        assert!(out.contains(
            "AND (\"d\".\"classoid\" = 1259) LEFT JOIN (SELECT CAST(NULL AS VARCHAR) AS schemaname,"
        ));
        assert!(
            out.contains(
                "WHERE false) AS \"stat\" ON (\"n\".\"nspname\" = \"stat\".\"schemaname\")"
            )
        );
        assert_eq!(param_count(&out), 2);
    }

    /// Queries Metabase v0.66.2 sends while it syncs, with pg_catalog
    /// relations named without their schema (from serve's debug log).
    #[test]
    fn metabase_unqualified_catalog_tables() {
        let enums = "SELECT nspname, typname FROM pg_type t JOIN pg_namespace n \
                     ON n.oid = t.typnamespace WHERE t.oid IN (SELECT DISTINCT enumtypid FROM pg_enum e)";
        assert_eq!(
            rewrite(enums),
            "SELECT nspname, typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n \
             ON n.oid = t.typnamespace WHERE t.oid IN (SELECT DISTINCT enumtypid FROM pg_catalog.pg_enum e)"
        );
        let fks = "SELECT \"fk_ns\".\"nspname\" AS \"fk-table-schema\" FROM \"pg_constraint\" AS \"c\" \
                   INNER JOIN \"pg_class\" AS \"fk_table\" ON \"c\".\"conrelid\" = \"fk_table\".\"oid\" \
                   INNER JOIN \"pg_namespace\" AS \"fk_ns\" ON \"c\".\"connamespace\" = \"fk_ns\".\"oid\" \
                   INNER JOIN \"pg_attribute\" AS \"fk_column\" ON \"c\".\"conrelid\" = \"fk_column\".\"attrelid\" \
                   WHERE fk_ns.nspname !~ '^information_schema|catalog_history|pg_' AND (\"c\".\"contype\" = 'f'::char)";
        assert_eq!(
            rewrite(fks),
            "SELECT \"fk_ns\".\"nspname\" AS \"fk-table-schema\" FROM pg_catalog.\"pg_constraint\" AS \"c\" \
             INNER JOIN pg_catalog.\"pg_class\" AS \"fk_table\" ON \"c\".\"conrelid\" = \"fk_table\".\"oid\" \
             INNER JOIN pg_catalog.\"pg_namespace\" AS \"fk_ns\" ON \"c\".\"connamespace\" = \"fk_ns\".\"oid\" \
             INNER JOIN pg_catalog.\"pg_attribute\" AS \"fk_column\" ON \"c\".\"conrelid\" = \"fk_column\".\"attrelid\" \
             WHERE fk_ns.nspname !~ '^information_schema|catalog_history|pg_' AND (\"c\".\"contype\" = 'f'::char)"
        );
    }

    /// The fields query of Metabase v0.66.2's sync (from serve's debug
    /// log, shortened to the parts the rules touch) and pgjdbc's
    /// getSchemas query.
    #[test]
    fn metabase_fields_and_schemas() {
        let fields = "SELECT \"c\".\"column_name\" AS \"name\", CASE WHEN \"c\".\"udt_schema\" \
                      IN ('public', 'pg_catalog') THEN FORMAT('%s', \"c\".\"udt_name\") \
                      ELSE FORMAT('\"%s\".\"%s\"', \"c\".\"udt_schema\", \"c\".\"udt_name\") END \
                      AS \"database-type\" FROM \"information_schema\".\"columns\" AS \"c\" \
                      WHERE (\"c\".\"table_schema\" IN ($2))";
        let out = rewrite(fields);
        assert!(!out.contains("FORMAT("), "{out}");
        assert!(out.contains("THEN printf('%s', \"c\".\"udt_name\")"));
        assert!(out.contains("ELSE printf('\"%s\".\"%s\"', \"c\".\"udt_schema\""));
        assert!(!out.contains("information_schema"), "{out}");
        assert!(out.contains("t.typname AS udt_name"));
        assert!(
            out.ends_with("WHERE a.attnum > 0) AS \"c\" WHERE (\"c\".\"table_schema\" IN ($2))")
        );
        assert_eq!(param_count(&out), 2);
        let schemas = "SELECT nspname AS \"TABLE_SCHEM\", current_database() AS \"TABLE_CATALOG\" \
                       FROM pg_catalog.pg_namespace  WHERE nspname <> 'pg_toast' AND \
                       (nspname !~ '^pg_temp_'  OR nspname = (pg_catalog.current_schemas(true))[1]) \
                       ORDER BY \"TABLE_SCHEM\"";
        assert!(rewrite(schemas).contains(
            "WHERE nspname <> 'pg_toast' AND left(nspname, 1) <> '_' AND (nspname !~ '^pg_temp_'"
        ));
    }

    /// Only bare catalog names right after FROM or JOIN change: qualified
    /// names, source tables, columns, literals and other words do not.
    #[test]
    fn catalog_names_are_qualified_only_where_they_are_tables() {
        for sql in [
            "SELECT * FROM pg_catalog.pg_type",
            "SELECT * FROM \"pg_catalog\".\"pg_class\"",
            "SELECT * FROM src.pg_type",
            "SELECT * FROM \"src\".\"pg_class\"",
            "SELECT * FROM memory.src.pg_class",
            "SELECT pg_type FROM src.t",
            "SELECT * FROM src.t WHERE x = 'FROM pg_type'",
            "SELECT * FROM src.t -- JOIN pg_class",
            "SELECT * FROM pg_types",
            "SELECT * FROM src.t, pg_class",
            "SELECT * FROM \"pg_class\".x",
            "SELECT * FROM pg_class.x",
        ] {
            assert_eq!(rewrite(sql), sql, "{sql}");
        }
        assert_eq!(
            rewrite("select * from\n  PG_CLASS c left join pg_index i on true"),
            "select * from\n  pg_catalog.PG_CLASS c left join pg_catalog.pg_index i on true"
        );
    }
}
