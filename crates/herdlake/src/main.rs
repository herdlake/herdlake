//! The `herdlake` command: `serve` runs the ingest, `install` and
//! `uninstall` set up and remove change capture, `sync` asks a running
//! `serve` for a new snapshot of a database, `query` runs SQL on a running
//! `serve`, `verify` compares the sources with the lake, `retype` changes the lake
//! type of a column, `purge` erases a database or tenant for good, `migrate` runs a schema
//! migration on polled databases, `publish` publishes the lake to the Iceberg catalog once.
//!
//! Exit codes: 2 for configuration and usage errors, 3 when another process
//! holds the lake's writer lock, 4 when `serve --until-caught-up` reached
//! `--max-run-s` before it caught up, 1 for every other error.

mod commands;
mod migrate;
mod publish;
mod purge;
mod retype;
mod serve;
mod status;
mod verify;

use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::Duration;

use herdlake_core::ConfigSource;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use herdlake_core::ConfigError;
use herdlake_lake::LockHeld;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "herdlake",
    version,
    about = "Syncs SQLite-family databases into a DuckLake lake"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the ingest until SIGTERM or Ctrl-C.
    Serve {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        /// Stop once every database was read since the start and what was
        /// read is in the lake, no snapshot is left and nothing is
        /// buffered (exit code 0).
        #[arg(long)]
        until_caught_up: bool,
        /// With --until-caught-up: stop after this many seconds even when
        /// not caught up (exit code 4). 1 to 3600, default 120.
        #[arg(long, requires = "until_caught_up", value_parser = clap::value_parser!(u64).range(1..=3600))]
        max_run_s: Option<u64>,
        /// Only answer queries, over the lake as it is: no source is read,
        /// push requests answer 503 with when to come back, nothing is
        /// committed or published.
        #[arg(long, conflicts_with = "until_caught_up")]
        query_only: bool,
    },
    /// Installs change capture and registers the databases. `serve` takes
    /// their initial snapshot.
    Install {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        /// Only this source.
        #[arg(long)]
        source: Option<String>,
        /// Only this database (needs --source).
        #[arg(long, requires = "source")]
        db: Option<String>,
    },
    /// Removes change capture. The lake keeps its data. Refused while
    /// `serve` runs, which would install it again.
    Uninstall {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: Option<String>,
        #[arg(long, requires = "source")]
        db: Option<String>,
    },
    /// Asks the running `serve` to snapshot a database again.
    Sync {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: String,
        #[arg(long)]
        db: String,
        /// Only this source table; repeat for more. All tables without it.
        #[arg(long = "table")]
        tables: Vec<String>,
    },
    /// Runs a read-only SQL query on the running `serve` and prints the
    /// rows. Needs `server.query_token`.
    Query {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        /// The SQL, e.g. "SELECT count(*) FROM app.orders".
        sql: String,
    },
    /// Prints the state of the running `serve`, or of the registry.
    Status {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
    },
    /// Compares a source with the lake, read-only.
    Verify {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: String,
        #[arg(long)]
        db: Option<String>,
        #[arg(long)]
        table: Option<String>,
        /// Request a new snapshot of what differs.
        #[arg(long)]
        repair: bool,
        /// Share of the platform API budget to use (D1).
        #[arg(long, default_value_t = 0.1)]
        api_share: f64,
    },
    /// Changes the lake type of a column to the one the configuration names.
    Retype {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: String,
        #[arg(long)]
        table: String,
        #[arg(long)]
        column: String,
    },
    /// Erases an uninstalled or deleted database from the lake for good.
    #[command(group(clap::ArgGroup::new("target").required(true).args(["db", "tenant"])))]
    Purge {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: String,
        #[arg(long)]
        db: Option<String>,
        #[arg(long)]
        tenant: Option<String>,
        /// Skip the confirmation prompt.
        #[arg(long)]
        yes: bool,
    },
    /// Runs a SQL migration file on polled databases.
    #[command(group(clap::ArgGroup::new("target").required(true).args(["db", "all_dbs"])))]
    Migrate {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: String,
        /// A database to migrate; repeat for more.
        #[arg(long)]
        db: Vec<String>,
        #[arg(long)]
        all_dbs: bool,
        /// File with the migration SQL.
        #[arg(long)]
        sql: PathBuf,
    },
    /// Installs the DuckDB extensions the lake uses into
    /// `HERDLAKE_EXTENSION_DIR` (used when building the Docker image).
    #[command(hide = true)]
    Extensions {
        #[command(subcommand)]
        action: ExtensionsAction,
    },
    /// Publishes the lake to the Iceberg catalog once, now.
    Publish {
        #[arg(short, long, default_value = "herdlake.toml")]
        config: ConfigSource,
        #[arg(long)]
        source: Option<String>,
        #[arg(long, requires = "source")]
        table: Option<String>,
    },
}

#[derive(Subcommand)]
enum ExtensionsAction {
    /// Downloads and installs ducklake, postgres, httpfs and parquet.
    Install,
}

/// A command line naming something the configuration does not have.
#[derive(Debug)]
pub struct UsageError(pub String);

impl std::fmt::Display for UsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

fn exit_code(e: &anyhow::Error) -> u8 {
    if e.chain()
        .any(|c| c.is::<ConfigError>() || c.is::<UsageError>())
    {
        2
    } else if e.chain().any(|c| c.is::<LockHeld>()) {
        3
    } else if e.chain().any(|c| c.is::<serve::NotCaughtUp>()) {
        4
    } else {
        1
    }
}

fn main() -> ExitCode {
    // SAFETY: first thing in main, no other thread exists yet.
    unsafe {
        herdlake_sources::disable_sqlite_memstatus();
    }
    let cli = Cli::parse();
    // The PostgreSQL client logs server notices (such as "schema already
    // exists") at info.
    let filter = EnvFilter::try_from_env("HERDLAKE_LOG")
        .unwrap_or_else(|_| EnvFilter::new("info,postgres=warn,tokio_postgres=warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();
    let result = match cli.command {
        Command::Serve {
            config,
            until_caught_up,
            max_run_s,
            query_only,
        } => serve::serve(
            &config,
            until_caught_up.then(|| Duration::from_secs(max_run_s.unwrap_or(120))),
            query_only,
        ),
        Command::Install { config, source, db } => {
            commands::install(&config, source.as_deref(), db.as_deref())
        }
        Command::Uninstall { config, source, db } => {
            commands::uninstall(&config, source.as_deref(), db.as_deref())
        }
        Command::Sync {
            config,
            source,
            db,
            tables,
        } => commands::sync(&config, &source, &db, &tables),
        Command::Query { config, sql } => commands::query(&config, &sql),
        Command::Status { config } => status::status_command(&config),
        Command::Verify {
            config,
            source,
            db,
            table,
            repair,
            api_share,
        } => verify::command(
            &config,
            &verify::VerifyArgs {
                source,
                db,
                table,
                repair,
                api_share,
            },
        ),
        Command::Retype {
            config,
            source,
            table,
            column,
        } => retype::command(&config, &source, &table, &column),
        Command::Purge {
            config,
            source,
            db,
            tenant,
            yes,
        } => purge::command(&config, &source, db, tenant, yes),
        Command::Migrate {
            config,
            source,
            db,
            all_dbs,
            sql,
        } => migrate::command(
            &config,
            &migrate::MigrateArgs {
                source,
                dbs: db,
                all_dbs,
                sql,
            },
        ),
        Command::Extensions {
            action: ExtensionsAction::Install,
        } => commands::install_extensions(),
        Command::Publish {
            config,
            source,
            table,
        } => publish::command(&config, source.as_deref(), table.as_deref()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e:#}");
            ExitCode::from(exit_code(&e))
        }
    }
}
