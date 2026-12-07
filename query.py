"""Run the demo query in DuckDB over the Parquet copy of SlateDB.

Usage: uv run --with duckdb query.py [data-dir]

The view `orders` resolves the LSM tree the way SlateDB does: for each
order_id it keeps the version with the highest sequence number, and drops
the order if that version is a delete.
"""

import json
import os
import sys
import time

import duckdb

data = sys.argv[1] if len(sys.argv) > 1 else "data"
state = json.load(open(os.path.join(data, "export.json")))
files = [os.path.join(data, "parquet", f) for f in state["files"].values()]
if not files:
    sys.exit("no Parquet files; run export first")

con = duckdb.connect()
con.execute(
    f"""
    CREATE VIEW versions AS SELECT * FROM read_parquet({files!r});
    CREATE VIEW orders AS
      SELECT order_id, customer_id, region, amount_cents, ts_ms
      FROM (
        SELECT * FROM versions
        QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY seq DESC) = 1
      )
      WHERE NOT deleted;
    """
)

started = time.time()
rows = con.execute(
    """
    SELECT region, count(*) AS orders, sum(amount_cents) AS amount_cents
    FROM orders GROUP BY region ORDER BY region
    """
).fetchall()
secs = time.time() - started

print("region   orders  amount_cents")
for region, n, total in rows:
    print(f"{region:<8} {n:>7} {total:>13}")
versions = con.execute("SELECT count(*) FROM versions").fetchone()[0]
print(f"duckdb query: {secs:.2f}s over {len(files)} Parquet files, {versions} row versions")
