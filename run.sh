#!/usr/bin/env bash
# Three rounds of writes; after each, export and run the query both ways.
# Usage: ./run.sh [orders]   (default 10,000,000)
set -euo pipefail
cd "$(dirname "$0")"
N=${1:-10000000}
B=target/release/slatedb-duckdb-demo
cargo build --release -q
rm -rf data

round() {
  echo "== $1"
  shift
  $B gen "$@"
  $B export
  $B scan > data/scan.txt
  uv run -q --with duckdb query.py > data/duckdb.txt
  cat data/duckdb.txt
  tail -1 data/scan.txt
  if diff <(head -9 data/scan.txt) <(head -9 data/duckdb.txt) > /dev/null; then
    echo "results: DuckDB matches SlateDB"
  else
    echo "results DIFFER"; diff data/scan.txt data/duckdb.txt; exit 1
  fi
}

round "round 1: load" --orders "$N" --seed 1 --settle-secs 30
round "round 2: more orders, updates and deletes; compaction runs" \
  --orders $((N / 5)) --updates $((N / 10)) --deletes $((N / 20)) --seed 2 --settle-secs 30
round "round 3: a small batch; only the new L0 SST is converted" \
  --orders $((N / 100)) --updates $((N / 200)) --deletes $((N / 400)) --seed 3
