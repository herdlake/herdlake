//! Publishes query results as Iceberg tables with atomic replacement.
//!
//! DuckDB can only delete Iceberg rows by writing delete files, which many
//! engines mishandle. So DuckDB writes the Parquet files, and this module
//! writes the manifests and swaps the snapshot in one REST commit.

use std::collections::HashMap;

use anyhow::{Context, Result, bail, ensure};
use duckdb::Connection;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, ManifestFile, ManifestList,
    ManifestListWriter, ManifestWriterBuilder, TableMetadata,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use reqwest::StatusCode;
use reqwest::blocking::{Client, RequestBuilder};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{S3Config, sql_str};

/// Snapshot property with the last batch contained in a change table.
const BATCH_PROPERTY: &str = "herdlake.batch";

#[derive(Debug, Clone)]
pub struct IcebergConfig {
    pub uri: String,
    pub warehouse: String,
    pub token: Option<String>,
    pub namespace: String,
    pub s3: S3Config,
}

impl IcebergConfig {
    /// The catalog from `compose.yml`.
    pub fn local() -> Self {
        Self {
            uri: "http://127.0.0.1:34902".into(),
            warehouse: "herdlake".into(),
            token: None,
            namespace: "herdlake_test".into(),
            s3: S3Config::local(),
        }
    }

    /// Attaches the catalog to DuckDB for reading the published tables.
    pub fn attach_sql(&self, name: &str) -> String {
        let auth = match &self.token {
            Some(token) => format!("TOKEN {}", sql_str(token)),
            None => "AUTHORIZATION_TYPE 'none'".to_owned(),
        };
        format!(
            "INSTALL iceberg; LOAD iceberg;
             ATTACH {} AS {name} (TYPE iceberg, URI {}, ACCESS_DELEGATION_MODE 'none', {auth});",
            sql_str(&self.warehouse),
            sql_str(&self.uri),
        )
    }
}

pub struct Publisher {
    config: IcebergConfig,
    http: Client,
    tables: String,
    files: FileIO,
    runtime: tokio::runtime::Runtime,
}

/// A fully written snapshot that no reader can see yet.
pub struct PreparedCommit {
    url: String,
    body: Value,
}

enum Change<'a> {
    Replace,
    Append {
        batch: i64,
        previous: &'a [ManifestFile],
    },
}

impl Publisher {
    pub fn connect(config: IcebergConfig) -> Result<Self> {
        let http = Client::builder().user_agent("herdlake").build()?;
        let mut request = http
            .get(format!("{}/v1/config", config.uri))
            .query(&[("warehouse", &config.warehouse)]);
        if let Some(token) = &config.token {
            request = request.bearer_auth(token);
        }
        let settings = read(request)?;
        let prefix = ["overrides", "defaults"]
            .iter()
            .find_map(|k| settings[k]["prefix"].as_str())
            .map(|p| format!("{p}/"))
            .unwrap_or_default();
        let namespaces = format!("{}/v1/{prefix}namespaces", config.uri);

        let scheme = if config.s3.use_ssl { "https" } else { "http" };
        let files = FileIOBuilder::new(std::sync::Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .with_props([
            ("s3.endpoint", format!("{scheme}://{}", config.s3.endpoint)),
            ("s3.access-key-id", config.s3.key.clone()),
            ("s3.secret-access-key", config.s3.secret.clone()),
            ("s3.region", config.s3.region.clone()),
            (
                "s3.path-style-access",
                (config.s3.url_style == "path").to_string(),
            ),
            ("s3.disable-config-load", "true".to_owned()),
            ("s3.disable-ec2-metadata", "true".to_owned()),
        ])
        .build();

        let publisher = Self {
            tables: format!("{namespaces}/{}/tables", config.namespace),
            config,
            http,
            files,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?,
        };
        let body = json!({ "namespace": [publisher.config.namespace] });
        let response = publisher
            .auth(publisher.http.post(&namespaces))
            .json(&body)
            .send()?;
        if !response.status().is_success() {
            // It exists already, or another process created it just now.
            read(
                publisher.auth(
                    publisher
                        .http
                        .get(format!("{namespaces}/{}", publisher.config.namespace)),
                ),
            )
            .with_context(|| format!("creating the namespace: {}", response.status()))?;
        }
        Ok(publisher)
    }

    /// Replaces the whole table with the result of `select`.
    pub fn publish_current(&self, conn: &Connection, select: &str, table: &str) -> Result<()> {
        self.commit(self.prepare_current(conn, select, table)?)
    }

    pub fn prepare_current(
        &self,
        conn: &Connection,
        select: &str,
        table: &str,
    ) -> Result<PreparedCommit> {
        let metadata = self.load_or_create(conn, select, table)?;
        self.write(conn, select, table, &metadata, Change::Replace)
    }

    /// Appends the rows of `select(after, upto)`: the batches after the last
    /// published one, up to and including `batch`. Later batches wait.
    pub fn publish_changes(
        &self,
        conn: &Connection,
        select: &dyn Fn(i64, i64) -> String,
        batch: i64,
        table: &str,
    ) -> Result<()> {
        match self.prepare_changes(conn, select, batch, table)? {
            Some(commit) => self.commit(commit),
            None => Ok(()),
        }
    }

    /// Stops right before the commit, like a process that dies there.
    pub fn write_changes_without_commit(
        &self,
        conn: &Connection,
        select: &dyn Fn(i64, i64) -> String,
        batch: i64,
        table: &str,
    ) -> Result<()> {
        self.prepare_changes(conn, select, batch, table).map(drop)
    }

    fn prepare_changes(
        &self,
        conn: &Connection,
        select: &dyn Fn(i64, i64) -> String,
        batch: i64,
        table: &str,
    ) -> Result<Option<PreparedCommit>> {
        let metadata = self.load_or_create(conn, &select(-1, -1), table)?;
        let mut published = -1;
        let mut previous = Vec::new();
        if let Some(snapshot) = metadata.current_snapshot() {
            published = snapshot
                .summary()
                .additional_properties
                .get(BATCH_PROPERTY)
                .context("the table was last written by something else")?
                .parse()?;
            let bytes = self
                .runtime
                .block_on(self.files.new_input(snapshot.manifest_list())?.read())?;
            previous = ManifestList::parse_with_version(&bytes, FormatVersion::V2)?
                .consume_entries()
                .into_iter()
                .collect();
        }
        if published >= batch {
            return Ok(None);
        }
        let change = Change::Append {
            batch,
            previous: &previous,
        };
        self.write(conn, &select(published, batch), table, &metadata, change)
            .map(Some)
    }

    /// Makes a prepared snapshot current, or fails if the table has moved on.
    pub fn commit(&self, commit: PreparedCommit) -> Result<()> {
        read(self.auth(self.http.post(&commit.url)).json(&commit.body))
            .context("committing")
            .map(drop)
    }

    fn write(
        &self,
        conn: &Connection,
        select: &str,
        table: &str,
        metadata: &TableMetadata,
        change: Change<'_>,
    ) -> Result<PreparedCommit> {
        let schema = metadata.current_schema();
        let ids: Vec<String> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| format!("{}: {}", sql_str(&f.name), f.id))
            .collect();
        let commit_id = Uuid::new_v4();
        let location = metadata.location();
        let path = format!("{location}/data/{commit_id}.parquet");
        let rows = conn
            .execute(
                &format!(
                    "COPY ({select}) TO {} (FORMAT parquet, COMPRESSION zstd, FIELD_IDS {{{}}})",
                    sql_str(&path),
                    ids.join(", ")
                ),
                [],
            )
            .context("writing the data file")? as u64;
        let bytes = self
            .runtime
            .block_on(self.files.new_input(&path)?.metadata())?
            .size;

        let parent = metadata.current_snapshot().map(|s| s.snapshot_id());
        let snapshot = (Uuid::new_v4().as_u64_pair().0 >> 1) as i64;
        let sequence = metadata.last_sequence_number() + 1;
        let (operation, mut summary, mut manifests) = match change {
            Change::Replace => ("overwrite", HashMap::new(), Vec::new()),
            Change::Append { batch, previous } => (
                "append",
                HashMap::from([(BATCH_PROPERTY.to_owned(), batch.to_string())]),
                previous.to_vec(),
            ),
        };
        let list = format!("{location}/metadata/snap-{snapshot}-{commit_id}.avro");
        self.runtime.block_on(async {
            if rows > 0 {
                let file = DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(path)
                    .file_format(DataFileFormat::Parquet)
                    .record_count(rows)
                    .file_size_in_bytes(bytes)
                    .partition_spec_id(metadata.default_partition_spec_id())
                    .build()?;
                let output = self
                    .files
                    .new_output(format!("{location}/metadata/{commit_id}-m0.avro"))?;
                let mut writer = ManifestWriterBuilder::new(
                    output,
                    Some(snapshot),
                    schema.clone(),
                    metadata.default_partition_spec().as_ref().clone(),
                )
                .build_v2_data();
                writer.add_file(file, sequence)?;
                manifests.push(writer.write_manifest_file().await?);
            }
            let output = self.files.new_output(&list)?;
            let mut writer =
                ManifestListWriter::v2(output.writer().await?, snapshot, parent, sequence);
            writer.add_manifests(manifests.into_iter())?;
            writer.close().await?;
            anyhow::Ok(())
        })?;

        summary.insert("operation".to_owned(), operation.to_owned());
        summary.insert("added-records".to_owned(), rows.to_string());
        let mut entry = json!({
            "snapshot-id": snapshot,
            "sequence-number": sequence,
            "timestamp-ms": chrono::Utc::now().timestamp_millis().max(metadata.last_updated_ms()),
            "manifest-list": list,
            "summary": summary,
            "schema-id": schema.schema_id(),
        });
        if let Some(parent) = parent {
            entry["parent-snapshot-id"] = json!(parent);
        }
        Ok(PreparedCommit {
            url: format!("{}/{table}", self.tables),
            body: json!({
                "identifier": { "namespace": [self.config.namespace], "name": table },
                // The second requirement makes this a compare-and-swap.
                "requirements": [
                    { "type": "assert-table-uuid", "uuid": metadata.uuid() },
                    { "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent },
                ],
                "updates": [
                    { "action": "add-snapshot", "snapshot": entry },
                    { "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot },
                ],
            }),
        })
    }

    fn load_or_create(
        &self,
        conn: &Connection,
        select: &str,
        table: &str,
    ) -> Result<TableMetadata> {
        let response = self
            .auth(self.http.get(format!("{}/{table}", self.tables)))
            .send()?;
        let loaded = if response.status() == StatusCode::NOT_FOUND {
            let body = json!({
                "name": table,
                "schema": { "type": "struct", "schema-id": 0, "fields": iceberg_fields(conn, select)? },
                "properties": { "format-version": "2" },
            });
            read(self.auth(self.http.post(&self.tables)).json(&body))
                .context("creating the table")?
        } else {
            ensure!(
                response.status().is_success(),
                "loading {table}: {}",
                response.status()
            );
            response.json()?
        };
        let metadata: TableMetadata = serde_json::from_value(loaded["metadata"].clone())?;
        ensure!(
            metadata.format_version() == FormatVersion::V2,
            "{table} is not a v2 table"
        );
        Ok(metadata)
    }

    fn auth(&self, request: RequestBuilder) -> RequestBuilder {
        match &self.config.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }
}

fn read(request: RequestBuilder) -> Result<Value> {
    let response = request.send()?;
    let status = response.status();
    let text = response.text()?;
    ensure!(
        status.is_success(),
        "catalog answered {status}: {}",
        text.chars().take(300).collect::<String>()
    );
    Ok(if text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text)?
    })
}

fn iceberg_fields(conn: &Connection, select: &str) -> Result<Vec<Value>> {
    let mut stmt = conn.prepare(&format!("DESCRIBE {select}"))?;
    let columns = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    columns
        .into_iter()
        .enumerate()
        .map(|(i, (name, duckdb_type))| {
            let kind = match duckdb_type.as_str() {
                "BIGINT" => "long",
                "INTEGER" => "int",
                "DOUBLE" => "double",
                "VARCHAR" => "string",
                "BLOB" => "binary",
                "TIMESTAMP" => "timestamp",
                other => bail!("column {name} has unsupported type {other}"),
            };
            Ok(json!({ "id": i + 1, "name": name, "required": false, "type": kind }))
        })
        .collect()
}
