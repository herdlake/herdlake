//! An Iceberg catalog in PostgreSQL, in the tables of the Iceberg JDBC
//! catalog (`iceberg_tables`, `iceberg_namespace_properties`), so Spark's
//! JDBC catalog, Trino and PyIceberg's `SqlCatalog` read what this writes.
//!
//! The tables are named without a schema: the connection's `search_path`
//! decides where they are. This never creates them; their SQL is in the
//! README.
//!
//! A commit reads the current metadata file, applies the same requirements
//! and updates a REST catalog would get with the `iceberg` crate, writes the
//! result as a new metadata file and swaps `metadata_location` with
//! `UPDATE ... WHERE metadata_location = <the one read>`. No row updated
//! means another writer got there first: the new file is deleted and the
//! commit fails with [`Conflict`], as a REST catalog's 409 would.

use std::str::FromStr;
use std::sync::{Arc, Mutex};

use ::iceberg::spec::{FormatVersion, Schema, TableMetadata, TableMetadataBuilder};
use ::iceberg::{MetadataLocation, TableCreation, TableRequirement, TableUpdate};
use anyhow::{Context, Result, anyhow, ensure};
use postgres::Client;
use serde_json::{Value, json};

use super::CatalogClient;
use super::files::{METADATA_SUFFIX, Storage, object_key};
use super::rest::Conflict;

/// The metadata files a table keeps: the current one and the nine before.
pub(crate) const KEPT_METADATA_FILES: usize = 10;

pub(crate) struct PgCatalog {
    conninfo: String,
    /// The `catalog_name` of every row read and written.
    name: String,
    /// One connection, opened again when it broke.
    client: Mutex<Option<Client>>,
    storage: Arc<Storage>,
    /// Runs with the table name after a commit wrote its metadata file and
    /// before it swaps the row. Only for tests of races.
    before_swap: Option<super::CommitHook>,
}

impl PgCatalog {
    /// Connects and checks that both catalog tables exist.
    pub(crate) fn connect(conninfo: &str, name: &str, storage: Arc<Storage>) -> Result<Self> {
        let catalog = Self {
            conninfo: conninfo.to_owned(),
            name: name.to_owned(),
            client: Mutex::new(None),
            storage,
            before_swap: None,
        };
        catalog.with_client(|c| {
            let row = c
                .query_one(
                    "SELECT to_regclass('iceberg_tables') IS NOT NULL, \
                            to_regclass('iceberg_namespace_properties') IS NOT NULL",
                    &[],
                )
                .map_err(|e| pg_error("checking the catalog tables", e))?;
            let (tables, properties): (bool, bool) = (row.get(0), row.get(1));
            ensure!(
                tables && properties,
                "the PostgreSQL catalog tables iceberg_tables and iceberg_namespace_properties \
                 are not on the connection's search_path; create them with the SQL in the README"
            );
            Ok(())
        })?;
        Ok(catalog)
    }

    fn with_client<T>(&self, f: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let mut guard = self.client.lock().unwrap_or_else(|e| e.into_inner());
        if guard.as_ref().is_none_or(Client::is_closed) {
            *guard = Some(crate::pg::connect(&self.conninfo)?);
        }
        f(guard.as_mut().expect("connected above"))
    }

    /// The table's `metadata_location`; `None` when there is no such table.
    fn location_of(&self, namespace: &str, table: &str) -> Result<Option<String>> {
        let row = self.with_client(|c| {
            c.query_opt(
                "SELECT metadata_location FROM iceberg_tables \
                 WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 \
                   AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)",
                &[&self.name, &namespace, &table],
            )
            .map_err(|e| pg_error("reading iceberg_tables", e))
        })?;
        match row {
            None => Ok(None),
            Some(row) => {
                let location: Option<String> = row.get(0);
                location
                    .map(Some)
                    .with_context(|| format!("{table} has no metadata_location"))
            }
        }
    }

    fn read(&self, location: &str) -> Result<TableMetadata> {
        let metadata = self.storage.read_metadata(location)?;
        ensure!(
            metadata.format_version() == FormatVersion::V2,
            "the table is not an Iceberg v2 table"
        );
        Ok(metadata)
    }

    /// Runs the statement that makes the new metadata file at `path`
    /// current. When it fails, the file is deleted if the statement surely
    /// did not commit (no connection, or the server refused it); a broken
    /// connection may hide a commit, so then the file stays, and pruning
    /// removes it later if it was not committed.
    fn swap(
        &self,
        path: &str,
        statement: impl FnOnce(&mut Client) -> Result<u64, postgres::Error>,
    ) -> Result<u64> {
        let done = match self.with_client(|c| Ok(statement(c))) {
            Ok(done) => done,
            Err(e) => {
                self.discard(path);
                return Err(e);
            }
        };
        done.map_err(|e| {
            if e.as_db_error().is_some() {
                self.discard(path);
            }
            pg_error("writing iceberg_tables", e)
        })
    }

    /// Deletes a metadata file that no row points to; a failure leaves it
    /// for the pruning of the next commits.
    fn discard(&self, path: &str) {
        if let Some(dir) = metadata_dir(path) {
            let _ = self.storage.delete_metadata(dir, &[path.to_owned()]);
        }
    }
}

impl CatalogClient for PgCatalog {
    fn ensure_namespace(&self, namespace: &str, location: Option<&str>) -> Result<()> {
        let mut properties = vec![("exists", "true")];
        properties.extend(location.map(|l| ("location", l)));
        self.with_client(|c| {
            for (key, value) in properties {
                c.execute(
                    "INSERT INTO iceberg_namespace_properties \
                       (catalog_name, namespace, property_key, property_value) \
                     VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                    &[&self.name, &namespace, &key, &value],
                )
                .map_err(|e| pg_error("writing iceberg_namespace_properties", e))
                .with_context(|| format!("creating namespace {namespace}"))?;
            }
            Ok(())
        })
    }

    fn load(&self, namespace: &str, table: &str) -> Result<Option<TableMetadata>> {
        match self.location_of(namespace, table)? {
            None => Ok(None),
            Some(location) => self
                .read(&location)
                .with_context(|| format!("loading {table}"))
                .map(Some),
        }
    }

    fn create(
        &self,
        namespace: &str,
        table: &str,
        fields: Vec<Value>,
        location: Option<&str>,
    ) -> Result<TableMetadata> {
        let location = location.context("the PostgreSQL catalog needs a location")?;
        let schema: Schema =
            serde_json::from_value(json!({ "type": "struct", "schema-id": 0, "fields": fields }))?;
        let mut properties = super::table_properties();
        // A field of the metadata here, not a property (v2 by default).
        properties.remove("format-version");
        // The metadata log then names exactly the files that are kept.
        properties.insert(
            "write.metadata.previous-versions-max".to_owned(),
            (KEPT_METADATA_FILES - 1).to_string(),
        );
        let creation = TableCreation::builder()
            .name(table.to_owned())
            .location(location.to_owned())
            .schema(schema)
            .properties(properties)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let path = MetadataLocation::try_new_with_metadata(&metadata)?;
        self.storage.write_metadata(&metadata, &path)?;
        let path = path.to_string();
        let inserted = self.swap(&path, |c| {
            c.execute(
                "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, \
                   metadata_location, previous_metadata_location, iceberg_type) \
                 VALUES ($1, $2, $3, $4, NULL, 'TABLE') ON CONFLICT DO NOTHING",
                &[&self.name, &namespace, &table, &path],
            )
        });
        match inserted.with_context(|| format!("creating {table}"))? {
            1 => Ok(metadata),
            _ => {
                // Another process created it just now.
                self.discard(&path);
                Err(Conflict.into())
            }
        }
    }

    fn commit(
        &self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
    ) -> Result<TableMetadata> {
        let current = self
            .location_of(namespace, table)?
            .with_context(|| format!("{table} does not exist in the catalog"))?;
        let metadata = self.read(&current)?;
        for requirement in requirements {
            let requirement: TableRequirement = serde_json::from_value(requirement)
                .context("an Iceberg commit requirement could not be read")?;
            if requirement.check(Some(&metadata)).is_err() {
                return Err(Conflict.into());
            }
        }
        let mut builder = TableMetadataBuilder::new_from_metadata(metadata, Some(current.clone()));
        for update in updates {
            let update: TableUpdate = serde_json::from_value(update)
                .context("an Iceberg commit update could not be read")?;
            builder = update.apply(builder)?;
        }
        let next = builder.build()?.metadata;
        let path = match MetadataLocation::from_str(&current) {
            Ok(old) => old.with_next_version(),
            Err(_) => MetadataLocation::try_new_with_metadata(&next)?,
        };
        self.storage.write_metadata(&next, &path)?;
        let path = path.to_string();
        if let Some(hook) = &self.before_swap
            && let Err(e) = hook(table)
        {
            self.discard(&path);
            return Err(e);
        }
        let swapped = self.swap(&path, |c| {
            c.execute(
                "UPDATE iceberg_tables \
                 SET metadata_location = $4, previous_metadata_location = $5 \
                 WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 \
                   AND metadata_location = $5",
                &[&self.name, &namespace, &table, &path, &current],
            )
        })?;
        if swapped == 0 {
            self.discard(&path);
            return Err(Conflict.into());
        }
        Ok(next)
    }

    /// Keeps the current metadata file and the nine newest before it.
    /// Files of a newer version than the current one belong to commits
    /// still under way and stay.
    fn prune_metadata(&self, namespace: &str, table: &str) -> Result<()> {
        let Some(current) = self.location_of(namespace, table)? else {
            return Ok(());
        };
        let (Some(dir), Some(newest)) = (metadata_dir(&current), metadata_version(&current)) else {
            return Ok(());
        };
        let current_key = object_key(&current);
        let mut older: Vec<(i64, String)> = self
            .storage
            .list_metadata(dir)?
            .into_iter()
            .filter(|p| object_key(p) != current_key)
            .filter_map(|p| metadata_version(&p).map(|v| (v, p)))
            .filter(|(v, _)| *v <= newest)
            .collect();
        older.sort_by_key(|(version, _)| std::cmp::Reverse(*version));
        let doomed: Vec<String> = older
            .into_iter()
            .skip(KEPT_METADATA_FILES - 1)
            .map(|(_, p)| p)
            .collect();
        self.storage.delete_metadata(dir, &doomed)
    }

    #[cfg(feature = "test-hooks")]
    fn set_before_swap(&mut self, hook: Option<super::CommitHook>) -> Result<()> {
        self.before_swap = hook;
        Ok(())
    }
}

/// The directory of a metadata file.
fn metadata_dir(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(dir, _)| dir)
}

/// The version of a `<version>-<uuid>.metadata.json` file.
fn metadata_version(path: &str) -> Option<i64> {
    let name = path.rsplit('/').next()?.strip_suffix(METADATA_SUFFIX)?;
    name.split_once('-')?.0.parse().ok()
}

/// A PostgreSQL error with the server's message (never the connection
/// string, which the driver does not quote).
fn pg_error(what: &str, e: postgres::Error) -> anyhow::Error {
    match e.as_db_error() {
        Some(db) => anyhow!("{what}: {}", db.message()),
        None => anyhow!("{what}: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_versions_come_from_file_names() {
        let path = "s3://b/t/metadata/00012-2f1c0f9e-9a3b-4c5d-8e7f-0a1b2c3d4e5f.metadata.json";
        assert_eq!(metadata_version(path), Some(12));
        assert_eq!(metadata_dir(path), Some("s3://b/t/metadata"));
        assert_eq!(metadata_version("s3://b/t/metadata/v3.metadata.json"), None);
        assert_eq!(metadata_version("s3://b/t/metadata/hl-snap-1.avro"), None);
    }
}
