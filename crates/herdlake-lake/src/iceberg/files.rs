//! The files of an Iceberg table: Parquet data files written by DuckDB,
//! manifests and manifest lists written with the `iceberg` crate, and
//! listing and deleting through opendal's S3 backend.
//!
//! Every file Herdlake writes is named `hl-...`; only such files are ever
//! deleted, and only under the table's own location.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use ::iceberg::MetadataLocation;
use ::iceberg::io::{FileIO, FileIOBuilder};
use ::iceberg::spec::{
    DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Manifest, ManifestFile,
    ManifestList, ManifestListWriter, ManifestWriterBuilder, PartitionSpec, PrimitiveType,
    SchemaRef, Struct, TableMetadata, Type,
};
use anyhow::{Context, Result, anyhow, bail};
use duckdb::Connection;
use herdlake_core::config::S3Section;
use iceberg_storage_opendal::OpenDalStorageFactory;
use opendal::Operator;

use crate::open::sql_str;

/// How table metadata files end.
pub(crate) const METADATA_SUFFIX: &str = ".metadata.json";

/// A live data file of a manifest, with the numbers inherited from its
/// manifest list entry filled in.
#[derive(Clone)]
pub(crate) struct LiveFile {
    pub(crate) file: DataFile,
    pub(crate) snapshot_id: i64,
    pub(crate) sequence: i64,
    pub(crate) file_sequence: i64,
}

/// What goes into a manifest that rewrites others.
pub(crate) enum Entry {
    Existing(LiveFile),
    Deleted(LiveFile),
}

pub(crate) struct Storage {
    io: FileIO,
    s3: S3Section,
    operators: Mutex<HashMap<String, Operator>>,
}

/// One runtime for every publisher in the process. opendal pools HTTP
/// connections in a process-wide client, and a pooled connection only
/// makes progress while the runtime that opened it runs: with a runtime
/// per publisher, one publisher could pick up a connection of another,
/// idle one and hang until the request times out.
fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    if let Some(rt) = RUNTIME.get() {
        return Ok(rt);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("herdlake-iceberg-io")
        .enable_all()
        .build()?;
    Ok(RUNTIME.get_or_init(|| rt))
}

/// `(bucket, key)` of an `s3://bucket/key` location.
fn split_location(location: &str) -> Result<(&str, &str)> {
    let rest = location
        .strip_prefix("s3://")
        .or_else(|| location.strip_prefix("s3a://"))
        .ok_or_else(|| anyhow!("only s3:// table locations are supported"))?;
    Ok(rest.split_once('/').unwrap_or((rest, "")))
}

/// `bucket/key` of an `s3://` URI with empty path segments removed, the
/// way object stores and opendal treat them; `None` for other URIs.
/// Files are compared by this, never by the URI text.
pub(crate) fn object_key(uri: &str) -> Option<String> {
    let (bucket, key) = split_location(uri).ok()?;
    let mut out = bucket.to_owned();
    for segment in key.split('/').filter(|s| !s.is_empty()) {
        out.push('/');
        out.push_str(segment);
    }
    Some(out)
}

/// The bucket and the key prefix (ending in `/`) of a table location;
/// refuses the bucket root, where "the table's files" would mean all.
fn table_prefix(location: &str) -> Result<(String, String)> {
    let full =
        object_key(location).ok_or_else(|| anyhow!("only s3:// table locations are supported"))?;
    match full.split_once('/') {
        Some((bucket, key)) => Ok((bucket.to_owned(), format!("{key}/"))),
        None => bail!("refusing to clean a table located at a bucket root"),
    }
}

/// An `hl-` file under a table location.
pub(crate) struct Listed {
    /// As the store lists it, `s3://bucket/key`.
    pub(crate) path: String,
    /// Its [`object_key`].
    pub(crate) key: String,
    pub(crate) modified: Option<SystemTime>,
}

impl Storage {
    pub(crate) fn new(s3: &S3Section) -> Result<Self> {
        let mut props = vec![
            ("s3.access-key-id", s3.key_id.clone()),
            ("s3.secret-access-key", s3.secret.clone()),
            ("s3.region", s3.region.clone()),
            ("s3.path-style-access", (s3.url_style == "path").to_string()),
            ("s3.disable-config-load", "true".to_owned()),
            ("s3.disable-ec2-metadata", "true".to_owned()),
        ];
        if let Some(endpoint) = s3.endpoint.as_deref() {
            props.push(("s3.endpoint", endpoint_url(s3, endpoint)));
        }
        if let Some(token) = s3.session_token.as_deref() {
            props.push(("s3.session-token", token.to_owned()));
        }
        let io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .with_props(props)
        .build();
        runtime()?;
        Ok(Self {
            io,
            s3: s3.clone(),
            operators: Mutex::new(HashMap::new()),
        })
    }

    fn operator(&self, bucket: &str) -> Result<Operator> {
        let mut operators = self.operators.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(op) = operators.get(bucket) {
            return Ok(op.clone());
        }
        let s3 = &self.s3;
        let mut builder = opendal::services::S3::default()
            .bucket(bucket)
            .region(&s3.region)
            .access_key_id(&s3.key_id)
            .secret_access_key(&s3.secret)
            .disable_config_load()
            .disable_ec2_metadata();
        if let Some(endpoint) = s3.endpoint.as_deref() {
            builder = builder.endpoint(&endpoint_url(s3, endpoint));
        }
        if let Some(token) = s3.session_token.as_deref() {
            builder = builder.session_token(token);
        }
        if s3.url_style != "path" {
            builder = builder.enable_virtual_host_style();
        }
        let op = Operator::new(builder).map_err(|e| anyhow!("opening the store: {}", e.kind()))?;
        operators.insert(bucket.to_owned(), op.clone());
        Ok(op)
    }

    /// Lets DuckDB write under `location` with the Iceberg credentials.
    pub(crate) fn prepare_duckdb(&self, conn: &Connection, location: &str) -> Result<()> {
        conn.execute_batch("INSTALL httpfs; LOAD httpfs;")
            .map_err(|_| anyhow!("loading httpfs failed"))?;
        // The statement text holds the secret; errors must not echo it.
        conn.execute_batch(&duckdb_secret_sql(&self.s3, location))
            .map_err(|_| anyhow!("creating the iceberg S3 secret failed"))
    }

    pub(crate) fn block_on<F: Future>(&self, f: F) -> F::Output {
        runtime()
            .expect("the runtime was built when the storage was")
            .block_on(f)
    }

    /// Writes the rows of `select` to `path` with the field ids of
    /// `schema`, and describes the file. Errors leave out DuckDB's text,
    /// which may quote row values.
    pub(crate) fn write_parquet(
        &self,
        conn: &Connection,
        select: &str,
        path: &str,
        schema: &SchemaRef,
        spec_id: i32,
    ) -> Result<DataFile> {
        let fields = schema.as_struct().fields();
        let ids: Vec<String> = fields
            .iter()
            .map(|f| format!("{}: {}", sql_str(&f.name), f.id))
            .collect();
        let rows = conn
            .execute(
                &format!(
                    "COPY ({select}) TO {} (FORMAT parquet, COMPRESSION zstd, FIELD_IDS {{{}}})",
                    sql_str(path),
                    ids.join(", ")
                ),
                [],
            )
            .map_err(|_| anyhow!("writing the data file failed"))? as u64;
        let size = self
            .block_on(self.io.new_input(path)?.metadata())
            .map_err(|e| anyhow!("reading the data file size: {}", e.kind()))?
            .size;
        let stats = column_stats(conn, path, schema)?;
        let mut builder = DataFileBuilder::default();
        builder
            .content(::iceberg::spec::DataContentType::Data)
            .file_path(path.to_owned())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(spec_id)
            .record_count(rows)
            .file_size_in_bytes(size)
            .column_sizes(stats.sizes)
            .value_counts(stats.values)
            .null_value_counts(stats.nulls)
            .lower_bounds(stats.lower)
            .upper_bounds(stats.upper);
        Ok(builder.build()?)
    }

    pub(crate) fn read_manifest_list(&self, path: &str) -> Result<Vec<ManifestFile>> {
        let bytes = self
            .block_on(self.io.new_input(path)?.read())
            .context("reading a manifest list")?;
        Ok(ManifestList::parse_with_version(&bytes, FormatVersion::V2)?
            .consume_entries()
            .into_iter()
            .collect())
    }

    /// The live data files of a manifest.
    pub(crate) fn read_manifest(&self, manifest: &ManifestFile) -> Result<Vec<LiveFile>> {
        let bytes = self
            .block_on(self.io.new_input(&manifest.manifest_path)?.read())
            .context("reading a manifest")?;
        let parsed = Manifest::parse_avro(&bytes)?;
        let live: Vec<LiveFile> = parsed
            .entries()
            .iter()
            .filter(|e| e.is_alive())
            .map(|e| LiveFile {
                file: e.data_file().clone(),
                snapshot_id: e.snapshot_id().unwrap_or(manifest.added_snapshot_id),
                sequence: e.sequence_number().unwrap_or(manifest.sequence_number),
                file_sequence: e.file_sequence_number.unwrap_or(manifest.sequence_number),
            })
            .collect();
        // Inheriting from a manifest that is not yet in a committed list
        // would give -1 (unassigned).
        if live.iter().any(|f| f.sequence < 0 || f.file_sequence < 0) {
            bail!("a manifest entry has no sequence number");
        }
        Ok(live)
    }

    /// The paths of the live data files of the manifest at `path`.
    pub(crate) fn live_paths(&self, path: &str) -> Result<Vec<String>> {
        let bytes = self
            .block_on(self.io.new_input(path)?.read())
            .context("reading a manifest")?;
        Ok(Manifest::parse_avro(&bytes)?
            .entries()
            .iter()
            .filter(|e| e.is_alive())
            .map(|e| e.file_path().to_owned())
            .collect())
    }

    /// A manifest that adds `added` in snapshot `snapshot`.
    pub(crate) fn write_added(
        &self,
        path: &str,
        snapshot: i64,
        sequence: i64,
        schema: &SchemaRef,
        spec: &PartitionSpec,
        added: DataFile,
    ) -> Result<ManifestFile> {
        let output = self.io.new_output(path)?;
        let mut writer =
            ManifestWriterBuilder::new(output, Some(snapshot), schema.clone(), spec.clone())
                .build_v2_data();
        writer.add_file(added, sequence)?;
        Ok(self.block_on(writer.write_manifest_file())?)
    }

    /// A manifest of existing and deleted entries, written in `snapshot`.
    pub(crate) fn write_rewritten(
        &self,
        path: &str,
        snapshot: i64,
        schema: &SchemaRef,
        spec: &PartitionSpec,
        entries: Vec<Entry>,
    ) -> Result<ManifestFile> {
        let output = self.io.new_output(path)?;
        let mut writer =
            ManifestWriterBuilder::new(output, Some(snapshot), schema.clone(), spec.clone())
                .build_v2_data();
        for entry in entries {
            match entry {
                Entry::Existing(f) => writer.add_existing_file(
                    f.file,
                    f.snapshot_id,
                    f.sequence,
                    Some(f.file_sequence),
                )?,
                Entry::Deleted(f) => {
                    writer.add_delete_file(f.file, f.sequence, Some(f.file_sequence))?
                }
            }
        }
        Ok(self.block_on(writer.write_manifest_file())?)
    }

    pub(crate) fn write_manifest_list(
        &self,
        path: &str,
        snapshot: i64,
        parent: Option<i64>,
        sequence: i64,
        manifests: Vec<ManifestFile>,
    ) -> Result<()> {
        self.block_on(async {
            let output = self.io.new_output(path)?;
            let mut writer =
                ManifestListWriter::v2(output.writer().await?, snapshot, parent, sequence);
            writer.add_manifests(manifests.into_iter())?;
            writer.close().await?;
            anyhow::Ok(())
        })
        .context("writing the manifest list")
    }

    /// Every `hl-` file under `location`, with its modification time.
    pub(crate) fn list_ours(&self, location: &str) -> Result<Vec<Listed>> {
        let (bucket, prefix) = table_prefix(location)?;
        let op = self.operator(&bucket)?;
        let entries = self
            .block_on(async { op.list_with(&prefix).recursive(true).await })
            .map_err(|e| anyhow!("listing the table files: {}", e.kind()))?;
        Ok(entries
            .into_iter()
            .filter(|e| e.metadata().is_file() && e.name().starts_with("hl-"))
            .filter_map(|e| {
                let path = format!("s3://{bucket}/{}", e.path().trim_start_matches('/'));
                let key = object_key(&path)?;
                key.starts_with(&format!("{bucket}/{prefix}"))
                    .then(|| Listed {
                        path,
                        key,
                        modified: e.metadata().last_modified().map(SystemTime::from),
                    })
            })
            .collect())
    }

    /// Reads a table metadata file.
    pub(crate) fn read_metadata(&self, path: &str) -> Result<TableMetadata> {
        self.block_on(TableMetadata::read_from(&self.io, path))
            .context("reading the table metadata file")
    }

    /// Writes `metadata` to `path`, a new metadata file.
    pub(crate) fn write_metadata(
        &self,
        metadata: &TableMetadata,
        path: &MetadataLocation,
    ) -> Result<()> {
        self.block_on(metadata.write_to(&self.io, path))
            .context("writing the table metadata file")
    }

    /// The `*.metadata.json` files directly in `dir` (a table's metadata
    /// directory), as `s3://bucket/key`.
    pub(crate) fn list_metadata(&self, dir: &str) -> Result<Vec<String>> {
        let (bucket, prefix) = table_prefix(dir)?;
        let op = self.operator(&bucket)?;
        let entries = self
            .block_on(async { op.list(&prefix).await })
            .map_err(|e| anyhow!("listing the table metadata files: {}", e.kind()))?;
        Ok(entries
            .into_iter()
            .filter(|e| e.metadata().is_file() && e.name().ends_with(METADATA_SUFFIX))
            .map(|e| format!("s3://{bucket}/{}", e.path().trim_start_matches('/')))
            .filter(|path| {
                object_key(path).is_some_and(|k| k.starts_with(&format!("{bucket}/{prefix}")))
            })
            .collect())
    }

    /// Deletes `paths`; each must be a `*.metadata.json` file directly in
    /// `dir`.
    pub(crate) fn delete_metadata(&self, dir: &str, paths: &[String]) -> Result<()> {
        let (bucket, prefix) = table_prefix(dir)?;
        let under = format!("{bucket}/{prefix}");
        let op = self.operator(&bucket)?;
        for path in paths {
            let key = object_key(path).unwrap_or_default();
            let name = key.strip_prefix(&under).unwrap_or("");
            if name.is_empty() || name.contains('/') || !name.ends_with(METADATA_SUFFIX) {
                bail!("refusing to delete a file that is not a metadata file of the table");
            }
            let (_, key) = split_location(path)?;
            self.block_on(op.delete(key))
                .map_err(|e| anyhow!("deleting an old metadata file: {}", e.kind()))?;
        }
        Ok(())
    }

    /// Deletes `paths`; each must be an `hl-` file under `location`.
    pub(crate) fn delete(&self, location: &str, paths: &[String]) -> Result<()> {
        let (bucket, prefix) = table_prefix(location)?;
        let under = format!("{bucket}/{prefix}");
        let op = self.operator(&bucket)?;
        for path in paths {
            let name = path.rsplit('/').next().unwrap_or("");
            let inside = object_key(path).is_some_and(|k| k.starts_with(&under));
            if !inside || !name.starts_with("hl-") {
                bail!("refusing to delete a file Herdlake did not write");
            }
            let (_, key) = split_location(path)?;
            self.block_on(op.delete(key))
                .map_err(|e| anyhow!("deleting an old table file: {}", e.kind()))?;
        }
        Ok(())
    }
}

fn endpoint_url(s3: &S3Section, endpoint: &str) -> String {
    if endpoint.contains("://") {
        endpoint.to_owned()
    } else {
        let scheme = if s3.use_ssl { "https" } else { "http" };
        format!("{scheme}://{endpoint}")
    }
}

#[derive(Default)]
struct Stats {
    sizes: HashMap<i32, u64>,
    values: HashMap<i32, u64>,
    nulls: HashMap<i32, u64>,
    lower: HashMap<i32, Datum>,
    upper: HashMap<i32, Datum>,
}

/// Column statistics from the Parquet footer. Bounds are written for
/// integer and timestamp columns only: their footer values convert
/// exactly, and the change retention reads the `_hl_committed_at` bound.
fn column_stats(conn: &Connection, path: &str, schema: &SchemaRef) -> Result<Stats> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT path_in_schema, num_values, stats_null_count, total_compressed_size, \
             stats_min_value, stats_max_value FROM parquet_metadata({})",
            sql_str(path)
        ))
        .map_err(|_| anyhow!("reading the data file statistics failed"))?;
    type Row = (
        String,
        i64,
        Option<i64>,
        i64,
        Option<String>,
        Option<String>,
    );
    let rows: Vec<Row> = stmt
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .and_then(|rows| rows.collect())
        .map_err(|_| anyhow!("reading the data file statistics failed"))?;
    let mut stats = Stats::default();
    // Columns where some row group has no bounds get none.
    let mut unbounded = HashSet::new();
    let mut lower: HashMap<i32, i64> = HashMap::new();
    let mut upper: HashMap<i32, i64> = HashMap::new();
    for (name, values, nulls, size, min, max) in rows {
        let Some(field) = schema.field_by_name(&name) else {
            continue;
        };
        let id = field.id;
        *stats.sizes.entry(id).or_default() += size as u64;
        *stats.values.entry(id).or_default() += values as u64;
        if let Some(nulls) = nulls {
            *stats.nulls.entry(id).or_default() += nulls as u64;
        }
        let Type::Primitive(ty) = field.field_type.as_ref() else {
            continue;
        };
        let bounds = match (min, max) {
            (Some(min), Some(max)) => parse_bound(ty, &min).zip(parse_bound(ty, &max)),
            // A row group of nulls only has no bounds, and needs none.
            (None, None) if nulls == Some(values) => continue,
            _ => None,
        };
        match bounds {
            Some((lo, hi)) => {
                let l = lower.entry(id).or_insert(lo);
                *l = (*l).min(lo);
                let u = upper.entry(id).or_insert(hi);
                *u = (*u).max(hi);
            }
            None => {
                unbounded.insert(id);
            }
        }
    }
    for (id, lo) in lower {
        if unbounded.contains(&id) {
            continue;
        }
        let Some(field) = schema.field_by_id(id) else {
            continue;
        };
        let hi = upper[&id];
        let datum = |v: i64| match field.field_type.as_ref() {
            Type::Primitive(PrimitiveType::Long) => Some(Datum::long(v)),
            Type::Primitive(PrimitiveType::Int) => i32::try_from(v).ok().map(Datum::int),
            Type::Primitive(PrimitiveType::Timestamp) => Some(Datum::timestamp_micros(v)),
            _ => None,
        };
        if let (Some(lo), Some(hi)) = (datum(lo), datum(hi)) {
            stats.lower.insert(id, lo);
            stats.upper.insert(id, hi);
        }
    }
    Ok(stats)
}

/// A footer bound as an integer: the value, or microseconds for timestamps.
fn parse_bound(ty: &PrimitiveType, text: &str) -> Option<i64> {
    match ty {
        PrimitiveType::Long | PrimitiveType::Int => text.parse().ok(),
        PrimitiveType::Timestamp => {
            chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                .ok()
                .map(|t| t.and_utc().timestamp_micros())
        }
        _ => None,
    }
}

/// The DuckDB secret that lets COPY write under `location` with `s3`,
/// including the session token of temporary credentials.
fn duckdb_secret_sql(s3: &S3Section, location: &str) -> String {
    let endpoint = s3
        .endpoint
        .as_ref()
        .map(|e| format!(", ENDPOINT {}", sql_str(e)))
        .unwrap_or_default();
    let session = s3
        .session_token
        .as_ref()
        .map(|t| format!(", SESSION_TOKEN {}", sql_str(t)))
        .unwrap_or_default();
    format!(
        "CREATE OR REPLACE SECRET hl_iceberg_s3 (TYPE s3, KEY_ID {}, SECRET {}, REGION {}, \
         URL_STYLE {}, USE_SSL {}, SCOPE {}{endpoint}{session});",
        sql_str(&s3.key_id),
        sql_str(&s3.secret),
        sql_str(&s3.region),
        sql_str(&s3.url_style),
        s3.use_ssl,
        sql_str(&format!("{}/", location.trim_end_matches('/'))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s3(session_token: Option<&str>) -> S3Section {
        S3Section {
            key_id: "k".into(),
            secret: "s".into(),
            session_token: session_token.map(str::to_owned),
            endpoint: Some("acc.r2.cloudflarestorage.com".into()),
            region: "auto".into(),
            url_style: "path".into(),
            use_ssl: true,
        }
    }

    #[test]
    fn the_duckdb_secret_carries_the_session_token_of_temporary_credentials() {
        let sql = duckdb_secret_sql(&s3(Some("tok")), "s3://b/ws/x/_iceberg/");
        assert!(sql.contains(", SESSION_TOKEN 'tok'"), "{sql}");
        assert!(sql.contains("SCOPE 's3://b/ws/x/_iceberg/'"), "{sql}");
        let sql = duckdb_secret_sql(&s3(None), "s3://b/ws/x/_iceberg");
        assert!(!sql.contains("SESSION_TOKEN"), "{sql}");
        // The statement runs as SQL: it must parse.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL httpfs; LOAD httpfs;").unwrap();
        conn.execute_batch(&duckdb_secret_sql(&s3(Some("tok")), "s3://b/p/"))
            .unwrap();
    }

    #[test]
    fn keys_ignore_how_a_path_is_spelled() {
        let listed = object_key("s3://b/wh/ns/t/metadata/hl-snap-1.avro");
        // A catalog location with a trailing slash, pasted as is.
        let recorded = object_key("s3://b/wh/ns/t//metadata/hl-snap-1.avro");
        assert_eq!(listed, recorded);
        assert_eq!(listed.as_deref(), Some("b/wh/ns/t/metadata/hl-snap-1.avro"));
        assert_eq!(object_key("file:///tmp/x"), None);
    }

    #[test]
    fn table_prefixes_end_in_one_slash_and_refuse_the_bucket_root() {
        for location in ["s3://b/wh/t", "s3://b/wh/t/", "s3://b/wh/t//"] {
            let (bucket, prefix) = table_prefix(location).unwrap();
            assert_eq!((bucket.as_str(), prefix.as_str()), ("b", "wh/t/"));
        }
        for root in ["s3://b", "s3://b/", "s3://b//"] {
            assert!(table_prefix(root).is_err(), "{root}");
        }
    }
}
