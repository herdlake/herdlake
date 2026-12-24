#!/usr/bin/env bash
# Reproduces the scale benchmark: prints the machine configuration, builds
# the release binaries and runs `p2_scale` with the arguments given here.
#
#   scripts/bench.sh --dbs 1000 --seconds 600
#   scripts/bench.sh --dbs 100 --seconds 120 --query-clients 4 --s3 seaweed --sample-memory-s 10 --publish
#
# The catalog database is created in (and dropped from) the PostgreSQL server
# in HERDLAKE_TEST_PG (default postgresql://postgres:postgres@127.0.0.1:34321).
# `--s3 seaweed` and `--publish` need the services of validation/compose.yml.
set -euo pipefail

start_dir="$PWD"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# cargo and the exec below must agree on a relative CARGO_TARGET_DIR: make it
# absolute against the directory the script was started from.
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  case "$CARGO_TARGET_DIR" in /*) ;; *) CARGO_TARGET_DIR="$start_dir/$CARGO_TARGET_DIR" ;; esac
  export CARGO_TARGET_DIR
fi
pg="${HERDLAKE_TEST_PG:-postgresql://postgres:postgres@127.0.0.1:34321}"

os="$(uname -s)"
if [ "$os" = "Darwin" ]; then
  cpu="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
  cores="$(sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
  mem_gb="$( (sysctl -n hw.memsize 2>/dev/null | awk '{printf "%.0f", $1 / 1e9}') || true)"
  osver="macOS $(sw_vers -productVersion 2>/dev/null || echo unknown)"
else
  cpu="$( (awk -F': ' '/^model name/ {print $2; exit}' /proc/cpuinfo 2>/dev/null) || true)"
  cores="$(nproc 2>/dev/null || echo unknown)"
  mem_gb="$( (awk '/^MemTotal:/ {printf "%.0f", $2 * 1024 / 1e9}' /proc/meminfo 2>/dev/null) || true)"
  osver="$( (. /etc/os-release 2>/dev/null && echo "${PRETTY_NAME:-}") || true) $(uname -r 2>/dev/null || true)"
fi

pgver=unknown
if command -v psql >/dev/null 2>&1; then
  pgver="$(psql "$pg/postgres" -Atc 'SHOW server_version' 2>/dev/null || echo unknown)"
  [ -n "$pgver" ] || pgver=unknown
fi

echo "machine: ${cpu:-unknown} | ${cores:-unknown} cores | ${mem_gb:-unknown} GB | ${osver:-unknown} | PostgreSQL $pgver"

cd "$root"
cargo build --release -p herdlake -p herdlake-validation --bin herdlake --bin p2_scale
target="${CARGO_TARGET_DIR:-$root/target}"
exec "$target/release/p2_scale" "$@"
