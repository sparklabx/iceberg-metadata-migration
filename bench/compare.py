"""Differential check: Python vs Go output for one table must be equivalent.

Runs each CLI, downloads its _migrated/ tree, and compares:
  - metadata.json: parsed JSON equal
  - every Avro file: same key set, same writer schema, same codec, same records
Then loads the Go output with pyiceberg StaticTable and scans it, proving the
rewritten paths resolve to real data files.

Usage: python bench/compare.py TABLE_NAME
"""

import io
import json
import os
import subprocess
import sys

import boto3
import fastavro
from pyiceberg.table import StaticTable

BUCKET = "dst-bucket"
s3 = boto3.client("s3")


def args(name: str, glue_table: str) -> list[str]:
    return [
        "--table-location",
        f"s3://{BUCKET}/warehouse/bench/{name}",
        "--source-prefix",
        "s3://src-bucket/warehouse",
        "--dest-prefix",
        f"s3://{BUCKET}/warehouse",
        "--glue-database",
        "bench",
        "--glue-table",
        glue_table,
        "--json",
    ]


def snapshot(prefix: str) -> dict[str, bytes]:
    out = {}
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix
    ):
        for o in page.get("Contents", []):
            out[o["Key"]] = s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()
    return out


def clear(prefix: str) -> None:
    for key in snapshot(prefix):
        s3.delete_object(Bucket=BUCKET, Key=key)


def avro(data: bytes):
    r = fastavro.reader(io.BytesIO(data))
    meta = {
        k: v for k, v in r.metadata.items() if k not in ("avro.schema", "avro.codec")
    }
    return r.writer_schema, r.metadata.get("avro.codec", "null"), list(r), meta


def main() -> None:
    name = sys.argv[1]
    prefix = f"warehouse/bench/{name}/_migrated/"
    outs, summaries = {}, {}
    for tool, cmd in (
        ("py", ["uv", "run", "iceberg-migrate"]),
        ("go", ["go/bin/iceberg-migrate"]),
    ):
        clear(prefix)
        p = subprocess.run(
            cmd + args(name, f"{name}_{tool}"), capture_output=True, text=True
        )
        assert p.returncode == 0, (tool, p.stdout, p.stderr)
        summaries[tool] = json.loads(p.stdout)
        outs[tool] = snapshot(prefix)

    py, go = outs["py"], outs["go"]
    assert py.keys() == go.keys(), set(py) ^ set(go)
    original_meta = {}
    avro_files = 0
    for key in py:
        if key.endswith(".metadata.json"):
            assert json.loads(py[key]) == json.loads(go[key]), key
            continue
        ps, pc, pr, _ = avro(py[key])
        gs, gc, gr, gmeta = avro(go[key])
        assert ps == gs, f"schema differs: {key}"
        assert pc == gc, f"codec differs: {key}"
        assert pr == gr, f"records differ: {key}"
        orig = s3.get_object(Bucket=BUCKET, Key=key.replace("_migrated/", ""))[
            "Body"
        ].read()
        original_meta = avro(orig)[3]
        assert gmeta == original_meta, f"go dropped header metadata: {key}"
        avro_files += 1

    md_key = summaries["go"]["metadata_s3_key"]
    tbl = StaticTable.from_metadata(
        f"s3://{BUCKET}/{md_key}",
        properties={
            "s3.endpoint": os.environ["AWS_ENDPOINT_URL_S3"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.path-style-access": "true",
            "s3.region": "us-east-1",
        },
    )
    rows = tbl.scan().to_arrow().num_rows
    py_meta_kept = bool(avro(py[next(k for k in py if not k.endswith(".json"))])[3])
    print(
        f"{name}: OK — {len(py)} files identical in content ({avro_files} avro), "
        f"go output scans {rows} rows via pyiceberg; "
        f"paths_rewritten py={summaries['py']['counts']['paths_rewritten']} "
        f"go={summaries['go']['counts']['paths_rewritten']}; "
        f"python keeps iceberg avro header metadata: {py_meta_kept}"
    )


if __name__ == "__main__":
    main()
