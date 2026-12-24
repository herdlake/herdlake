"""Reads a published table with PyIceberg, independently of DuckDB.

  dump TABLE OUT   write all rows to a local Parquet file, print a JSON summary
  watch TABLE      print "ready", count rows until stdin closes, print what was seen
  schema TABLE     print the current schema: a JSON list of {name, id, type}
  files TABLE      print the location, the snapshot count, every file the
                   snapshots reference and the live data files of the
                   current snapshot

The connection comes from the ICEBERG_* and S3_* environment variables:
a REST catalog, or with `--sql-catalog URI --catalog-name NAME` before the
mode, PyIceberg's SqlCatalog on the PostgreSQL catalog tables (URI is a
`postgresql://` connection string, its query string passed to psycopg2).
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


def files(table):
    io = table.io
    referenced = set()
    for snapshot in table.metadata.snapshots:
        referenced.add(snapshot.manifest_list)
        for manifest in snapshot.manifests(io):
            referenced.add(manifest.manifest_path)
            for entry in manifest.fetch_manifest_entry(io, discard_deleted=True):
                referenced.add(entry.data_file.file_path)
    current = table.current_snapshot()
    data_files = []
    sequences = []
    if current is not None:
        for manifest in current.manifests(io):
            for entry in manifest.fetch_manifest_entry(io, discard_deleted=False):
                sequences.append([entry.sequence_number, entry.file_sequence_number])
                if entry.status.value != 2:
                    data_files.append(entry.data_file.file_path)
    return {
        "location": table.metadata.location,
        "snapshots": len(table.metadata.snapshots),
        "referenced": sorted(referenced),
        "data_files": sorted(data_files),
        "sequences": sequences,
    }


def open_catalog(args):
    props = {key: os.environ[var] for key, var in ENV.items() if os.environ.get(var)}
    if args[:1] == ["--sql-catalog"]:
        uri, flag, catalog_name = args[1:4]
        if flag != "--catalog-name":
            sys.exit("--sql-catalog needs --catalog-name")
        for key in ("uri", "warehouse", "token"):
            props.pop(key, None)
        uri = uri.replace("postgresql://", "postgresql+psycopg2://", 1)
        from pyiceberg.catalog.sql import SqlCatalog

        catalog = SqlCatalog(catalog_name, uri=uri, init_catalog_tables="false", **props)
        return catalog, args[4:]
    return load_catalog("herdlake", type="rest", **props), args


def main():
    catalog, args = open_catalog(sys.argv[1:])
    mode, name = args[:2]
    sys.argv = [sys.argv[0]] + args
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
    elif mode == "schema":
        schema = catalog.load_table(name).schema()
        print(
            json.dumps(
                [
                    {"name": f.name, "id": f.field_id, "type": str(f.field_type)}
                    for f in schema.fields
                ]
            )
        )
    elif mode == "files":
        print(json.dumps(files(catalog.load_table(name))))
    else:
        sys.exit(f"unknown mode {mode}")


main()
