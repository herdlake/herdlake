//! AWS Signature Version 4 for catalog requests (AWS Glue and S3 Tables).

use std::fmt::Write as _;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Url;
use reqwest::blocking::Request;
use reqwest::header::{AUTHORIZATION, HeaderName, HeaderValue};
use sha2::{Digest, Sha256};

/// What a request is signed with.
pub(crate) struct SigV4Creds {
    pub(crate) key_id: String,
    pub(crate) secret: String,
    pub(crate) session_token: Option<String>,
    pub(crate) region: String,
    pub(crate) service: String,
}

/// Signs `req` as sent at `now`: adds `x-amz-date`,
/// `x-amz-content-sha256`, `x-amz-security-token` (with a session token)
/// and `authorization`. The body must be in memory.
pub(crate) fn sign(req: &mut Request, creds: &SigV4Creds, now: DateTime<Utc>) -> Result<()> {
    let body = match req.body() {
        Some(body) => body.as_bytes().context("cannot sign a streamed body")?,
        None => b"",
    };
    let payload = sha256_hex(body);
    let url = req.url();
    let host = url.host_str().context("the iceberg uri has no host")?;
    let host = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let date = timestamp(now);
    // Sorted by name, as `authorization` needs them.
    let mut headers = vec![
        ("host", host.as_str()),
        ("x-amz-content-sha256", payload.as_str()),
        ("x-amz-date", date.as_str()),
    ];
    if let Some(token) = &creds.session_token {
        headers.push(("x-amz-security-token", token));
    }
    let authorization = authorization(req.method().as_str(), url, &headers, &payload, creds, now);
    let mut set = Vec::new();
    for (name, value) in headers.iter().filter(|(name, _)| *name != "host") {
        set.push((HeaderName::from_static(name), HeaderValue::from_str(value)));
    }
    set.push((AUTHORIZATION, HeaderValue::from_str(&authorization)));
    for (name, value) in set {
        // The error would echo the value.
        let mut value = value
            .ok()
            .context("a signing value is not a valid header")?;
        value.set_sensitive(true);
        req.headers_mut().insert(name, value);
    }
    Ok(())
}

/// The `authorization` value for a request with exactly these headers to
/// sign: lower-case names, sorted.
fn authorization(
    method: &str,
    url: &Url,
    headers: &[(&str, &str)],
    payload_hash: &str,
    creds: &SigV4Creds,
    now: DateTime<Utc>,
) -> String {
    let names: Vec<&str> = headers.iter().map(|(name, _)| *name).collect();
    let signed = names.join(";");
    let mut canonical_headers = String::new();
    for (name, value) in headers {
        let _ = writeln!(canonical_headers, "{name}:{}", value.trim());
    }
    let request = format!(
        "{method}\n{}\n{}\n{canonical_headers}\n{signed}\n{payload_hash}",
        canonical_path(url, &creds.service),
        canonical_query(url),
    );
    let date = timestamp(now);
    let day = &date[..8];
    let SigV4Creds {
        key_id,
        secret,
        region,
        service,
        ..
    } = creds;
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(request.as_bytes())
    );
    let mut key = hmac(format!("AWS4{secret}").as_bytes(), day);
    for part in [region.as_str(), service, "aws4_request"] {
        key = hmac(&key, part);
    }
    let signature = hex(&hmac(&key, &to_sign));
    format!(
        "AWS4-HMAC-SHA256 Credential={key_id}/{scope}, SignedHeaders={signed}, \
         Signature={signature}"
    )
}

/// The path as sent for `s3`; every other service wants each of its
/// segments percent encoded once more (`%20` becomes `%2520`).
pub(super) fn canonical_path(url: &Url, service: &str) -> String {
    if service == "s3" {
        return url.path().to_owned();
    }
    let segments: Vec<String> = url.path().split('/').map(encode).collect();
    segments.join("/")
}

/// The query with every name and value percent encoded, sorted.
fn canonical_query(url: &Url) -> String {
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(name, value)| (encode(&name), encode(&value)))
        .collect();
    pairs.sort();
    let pairs: Vec<String> = pairs.iter().map(|(n, v)| format!("{n}={v}")).collect();
    pairs.join("&")
}

/// Percent encodes all but the unreserved characters.
fn encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn timestamp(now: DateTime<Utc>) -> String {
    now.format("%Y%m%dT%H%M%SZ").to_string()
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use reqwest::blocking::Client;

    use super::*;

    fn creds(session_token: Option<&str>) -> SigV4Creds {
        SigV4Creds {
            key_id: "AKIDEXAMPLE".to_owned(),
            secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: session_token.map(str::to_owned),
            region: "us-east-1".to_owned(),
            service: "service".to_owned(),
        }
    }

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2015, 8, 30, 12, 36, 0).unwrap()
    }

    // The two cases of the AWS SigV4 test suite sign exactly these headers,
    // without `x-amz-content-sha256`, so they go through `authorization`.

    #[test]
    fn get_vanilla() {
        let url = Url::parse("https://example.amazonaws.com/").unwrap();
        let headers = [
            ("host", "example.amazonaws.com"),
            ("x-amz-date", "20150830T123600Z"),
        ];
        assert_eq!(
            authorization("GET", &url, &headers, &sha256_hex(b""), &creds(None), at()),
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
    }

    #[test]
    fn post_x_www_form_urlencoded() {
        let url = Url::parse("https://example.amazonaws.com/").unwrap();
        let headers = [
            ("content-type", "application/x-www-form-urlencoded"),
            ("host", "example.amazonaws.com"),
            ("x-amz-date", "20150830T123600Z"),
        ];
        assert_eq!(
            authorization(
                "POST",
                &url,
                &headers,
                &sha256_hex(b"Param1=value1"),
                &creds(None),
                at()
            ),
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=content-type;host;x-amz-date, \
             Signature=ff11897932ad3f4e8b18135d722051e5ac45fc38421b1da7b9d196a0fe09473a"
        );
    }

    #[test]
    fn the_path_is_encoded_again_except_for_s3() {
        let url = Url::parse("https://h/v1/namespaces/a b/tables/x%y:z").unwrap();
        assert_eq!(url.path(), "/v1/namespaces/a%20b/tables/x%y:z");
        assert_eq!(
            canonical_path(&url, "glue"),
            "/v1/namespaces/a%2520b/tables/x%25y%3Az"
        );
        let slash = Url::parse("https://h/v1/catalogs%2F123/").unwrap();
        assert_eq!(canonical_path(&slash, "s3tables"), "/v1/catalogs%252F123/");
        assert_eq!(canonical_path(&url, "s3"), url.path());
    }

    #[test]
    fn query_is_sorted_and_percent_encoded() {
        let url = Url::parse("https://h/v1/config?warehouse=a+b%3Ac%2Fd&a=1").unwrap();
        assert_eq!(canonical_query(&url), "a=1&warehouse=a%20b%3Ac%2Fd");
    }

    #[test]
    fn a_request_gets_the_signed_headers() {
        let mut req = Client::new()
            .post("http://127.0.0.1:1/v1/namespaces")
            .body("{}")
            .build()
            .unwrap();
        sign(&mut req, &creds(None), at()).unwrap();
        let header = |name: &str| req.headers()[name].to_str().unwrap().to_owned();
        assert_eq!(header("x-amz-date"), "20150830T123600Z");
        assert_eq!(header("x-amz-content-sha256"), sha256_hex(b"{}"));
        assert!(
            header("authorization")
                .contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date, ")
        );
        assert!(!req.headers().contains_key("x-amz-security-token"));
    }

    #[test]
    fn session_token_is_signed() {
        let mut req = Client::new()
            .get("https://example.amazonaws.com/")
            .build()
            .unwrap();
        sign(&mut req, &creds(Some("the-session-token")), at()).unwrap();
        assert_eq!(req.headers()["x-amz-security-token"], "the-session-token");
        assert_eq!(req.headers()["x-amz-content-sha256"], sha256_hex(b""));
        let authorization = req.headers()["authorization"].to_str().unwrap();
        assert!(
            authorization.contains(
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
            ),
            "{authorization}"
        );
    }
}
