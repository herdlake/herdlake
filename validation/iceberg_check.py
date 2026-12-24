"""Reads a published table with PyIceberg, independently of DuckDB.

  dump TABLE OUT   write all rows to a local Parquet file, print a JSON summary
  watch TABLE      print "ready", count rows until stdin closes, print what was seen

The connection comes from the ICEBERG_* and S3_* environment variables.
"""

import collections
import json
import os
import select
import sys

import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

ENV = {
    "uri": "ICEBERG_URI",
    "warehouse": "ICEBERG_WAREHOUSE",
    "token": "ICEBERG_TOKEN",
    "s3.endpoint": "S3_ENDPOINT",
    "s3.access-key-id": "S3_KEY",
    "s3.secret-access-key": "S3_SECRET",
    "s3.region": "S3_REGION",
}


def main():
    mode, name = sys.argv[1:3]
    props = {key: os.environ[var] for key, var in ENV.items() if os.environ.get(var)}
    catalog = load_catalog("herdlake", type="rest", **props)
    if mode == "dump":
        table = catalog.load_table(name)
        rows = table.scan().to_arrow()
        pq.write_table(rows, sys.argv[3])
        deletes = sum(len(task.delete_files) for task in table.scan().plan_files())
        print(json.dumps({"rows": rows.num_rows, "delete_files": deletes}))
    elif mode == "watch":
        catalog.load_table(name).scan().to_arrow()
        print("ready", flush=True)
        seen = collections.Counter()
        while not select.select([sys.stdin], [], [], 0)[0]:
            seen[catalog.load_table(name).scan().to_arrow().num_rows] += 1
        print(json.dumps(seen))
    else:
        sys.exit(f"unknown mode {mode}")


main()
