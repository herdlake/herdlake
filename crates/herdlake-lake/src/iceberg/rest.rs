//! A minimal Iceberg REST catalog client: config, namespaces, load, create
//! and conditional commits. Error texts carry the HTTP status and the
//! catalog's own message, never the credentials.

use ::iceberg::spec::{FormatVersion, TableMetadata};
use anyhow::{Context, Result, anyhow, ensure};
use chrono::Utc;
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};

use super::CatalogClient;
use super::sigv4::{self, SigV4Creds};

/// How catalog requests authenticate.
pub(crate) enum Auth {
    /// Sends the token, when there is one.
    Bearer(Option<String>),
    SigV4(SigV4Creds),
}

pub(crate) struct Rest {
    http: Client,
    /// `<uri>/v1/<prefix>/`, ending in a slash.
    base: Url,
    auth: Auth,
}

/// The catalog refused a commit because the table moved on (HTTP 409).
#[derive(Debug)]
pub(crate) struct Conflict;

impl std::fmt::Display for Conflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the catalog rejected the commit because the table changed (409)")
    }
}

impl std::error::Error for Conflict {}

impl Rest {
    /// Reads `/v1/config` for the warehouse and remembers its prefix.
    pub(crate) fn connect(uri: &str, warehouse: &str, auth: Auth) -> Result<Self> {
        let http = Client::builder()
            .user_agent("herdlake")
            .timeout(std::time::Duration::from_secs(120))
            .build()?;
        let root = Url::parse(&format!("{}/", uri.trim_end_matches('/')))
            .context("the iceberg uri is not a URL")?;
        let mut rest = Self {
            http,
            base: root.join("v1/")?,
            auth,
        };
        let mut url = rest.base.join("config")?;
        url.query_pairs_mut().append_pair("warehouse", warehouse);
        let settings = rest
            .read(rest.http.get(url))
            .context("reading /v1/config")?;
        if let Some(prefix) = ["overrides", "defaults"]
            .iter()
            .find_map(|k| settings[k]["prefix"].as_str())
            .filter(|p| !p.trim_matches('/').is_empty())
        {
            // Into the path as returned: it may hold several segments
            // (Glue's `catalogs/<account>`) and percent escapes (the ARN
            // of S3 Tables). `set_path` leaves `%` alone.
            let mut base = rest.base.clone();
            base.set_path(&format!("{}{}/", base.path(), prefix.trim_matches('/')));
            rest.base = base;
        }
        Ok(rest)
    }

    fn url(&self, segments: &[&str]) -> Result<Url> {
        let mut url = self.base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| anyhow!("the iceberg uri cannot be a base"))?;
            path.pop_if_empty();
            for s in segments {
                path.push(s);
            }
        }
        Ok(url)
    }

    fn send(&self, request: RequestBuilder) -> Result<Response> {
        let unreachable =
            |e: reqwest::Error| anyhow!("the catalog is unreachable: {}", e.without_url());
        match &self.auth {
            Auth::Bearer(token) => match token {
                Some(token) => request.bearer_auth(token),
                None => request,
            }
            .send()
            .map_err(unreachable),
            Auth::SigV4(creds) => {
                let mut request = request.build().map_err(unreachable)?;
                sigv4::sign(&mut request, creds, Utc::now())?;
                self.http.execute(request).map_err(unreachable)
            }
        }
    }

    fn read(&self, request: RequestBuilder) -> Result<Value> {
        let response = self.send(request)?;
        self.body(response)
    }

    fn body(&self, response: Response) -> Result<Value> {
        let status = response.status();
        let text = response.text().unwrap_or_default();
        if status == StatusCode::CONFLICT {
            return Err(Conflict.into());
        }
        ensure!(
            status.is_success(),
            "the catalog answered {status}: {}",
            self.message(&text)
        );
        Ok(if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).context("the catalog answered with invalid JSON")?
        })
    }

    /// The catalog's error message, short and without credentials. AWS
    /// may quote the whole signed request, session token included.
    fn message(&self, text: &str) -> String {
        let parsed: Option<Value> = serde_json::from_str(text).ok();
        let mut message = parsed
            .as_ref()
            .and_then(|v| v["error"]["message"].as_str())
            .unwrap_or(text)
            .to_owned();
        let secrets = match &self.auth {
            Auth::Bearer(token) => [token.as_deref(), None],
            Auth::SigV4(creds) => [Some(creds.secret.as_str()), creds.session_token.as_deref()],
        };
        // Before cutting, so that no half of a secret is left.
        for secret in secrets.into_iter().flatten().filter(|s| !s.is_empty()) {
            message = message.replace(secret, "<redacted>");
        }
        message.chars().take(300).collect()
    }
}

impl CatalogClient for Rest {
    /// Creates the namespace unless it exists, at `location` when given.
    fn ensure_namespace(&self, namespace: &str, location: Option<&str>) -> Result<()> {
        let response = self.send(self.http.head(self.url(&["namespaces", namespace])?))?;
        if response.status().is_success() {
            return Ok(());
        }
        let mut body = json!({ "namespace": [namespace] });
        if let Some(location) = location {
            body["properties"] = json!({ "location": location });
        }
        let response = self.send(self.http.post(self.url(&["namespaces"])?).json(&body))?;
        // 409: another process created it just now.
        if response.status() == StatusCode::CONFLICT {
            return Ok(());
        }
        self.body(response)
            .with_context(|| format!("creating namespace {namespace}"))
            .map(drop)
    }

    /// The table's metadata; `None` when it does not exist.
    fn load(&self, namespace: &str, table: &str) -> Result<Option<TableMetadata>> {
        let url = self.url(&["namespaces", namespace, "tables", table])?;
        let response = self.send(self.http.get(url))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let loaded = self
            .body(response)
            .with_context(|| format!("loading {table}"))?;
        metadata(&loaded).map(Some)
    }

    /// Creates an unpartitioned v2 table with `fields` (Iceberg JSON), at
    /// `location` or where the catalog puts it.
    fn create(
        &self,
        namespace: &str,
        table: &str,
        fields: Vec<Value>,
        location: Option<&str>,
    ) -> Result<TableMetadata> {
        let body = create_body(table, fields, location);
        let url = self.url(&["namespaces", namespace, "tables"])?;
        let response = self.send(self.http.post(url).json(&body))?;
        if response.status() == StatusCode::CONFLICT {
            // Another process created it just now.
            return self
                .load(namespace, table)?
                .with_context(|| format!("{table} vanished after creation"));
        }
        let created = self
            .body(response)
            .with_context(|| format!("creating {table}"))?;
        metadata(&created)
    }

    /// Commits `updates` if `requirements` hold; the new metadata.
    fn commit(
        &self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
    ) -> Result<TableMetadata> {
        let body = json!({
            "identifier": { "namespace": [namespace], "name": table },
            "requirements": requirements,
            "updates": updates,
        });
        let url = self.url(&["namespaces", namespace, "tables", table])?;
        let committed = self.read(self.http.post(url).json(&body))?;
        metadata(&committed)
    }
}

fn metadata(response: &Value) -> Result<TableMetadata> {
    let metadata: TableMetadata = serde_json::from_value(response["metadata"].clone())
        .context("the catalog sent table metadata this client cannot read")?;
    ensure!(
        metadata.format_version() == FormatVersion::V2,
        "the table is not an Iceberg v2 table"
    );
    Ok(metadata)
}

/// The body of a create-table request. `stage-create` is optional in the spec,
/// but S3 Tables refuses a request without it.
fn create_body(table: &str, fields: Vec<Value>, location: Option<&str>) -> Value {
    let mut body = json!({
        "name": table,
        "schema": { "type": "struct", "schema-id": 0, "fields": fields },
        "properties": super::table_properties(),
        "stage-create": false,
    });
    if let Some(location) = location {
        body["location"] = json!(location);
    }
    body
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    use super::*;

    /// A catalog that answers one `/v1/config` request with `prefix`.
    fn catalog_with_prefix(prefix: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let answer = json!({ "defaults": {}, "overrides": { "prefix": prefix } }).to_string();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() > 2 {
                line.clear();
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            )
            .unwrap();
        });
        uri
    }

    #[test]
    fn a_prefix_with_slashes_makes_several_segments() {
        for prefix in ["catalogs/123", "/catalogs/123/"] {
            let uri = catalog_with_prefix(prefix);
            let rest = Rest::connect(&uri, "w", Auth::Bearer(None)).unwrap();
            let url = rest.url(&["namespaces", "n", "tables", "t"]).unwrap();
            assert_eq!(url.path(), "/v1/catalogs/123/namespaces/n/tables/t");
        }
    }

    #[test]
    fn an_encoded_prefix_is_sent_as_returned() {
        // The form S3 Tables documents: a URL-encoded table bucket ARN.
        let prefix = "arn%3Aaws%3As3tables%3Aus-east-1%3A111%3Abucket%2Fb";
        let uri = catalog_with_prefix(prefix);
        let rest = Rest::connect(&uri, "w", Auth::Bearer(None)).unwrap();
        let url = rest.url(&["namespaces", "n"]).unwrap();
        assert_eq!(url.path(), format!("/v1/{prefix}/namespaces/n"));
        assert_eq!(
            sigv4::canonical_path(&url, "s3tables"),
            "/v1/arn%253Aaws%253As3tables%253Aus-east-1%253A111%253Abucket%252Fb/namespaces/n"
        );
    }
    #[test]
    fn a_create_request_says_it_is_not_staged() {
        let body = create_body("t", vec![], None);
        assert_eq!(body["stage-create"], json!(false));
        assert!(body.get("location").is_none());
        let body = create_body("t", vec![], Some("s3://b/p/"));
        assert_eq!(body["location"], json!("s3://b/p/"));
    }
}
