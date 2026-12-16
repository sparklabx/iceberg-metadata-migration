"""Seed Iceberg tables on RustFS for the Python-vs-Go benchmark.

Writes real tables with pyiceberg (SQL catalog) under s3://src-bucket/warehouse,
then server-side copies every object to s3://dst-bucket/warehouse — the
"data already landed on S3 with stale paths" state the migration tool expects.

Usage: python bench/seed.py NAME SNAPSHOTS FILES_PER_SNAPSHOT [CODEC]
CODEC is the Avro codec pyiceberg uses for manifests (deflate, zstd, null...).
"""

import os
import sys

import boto3
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DoubleType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL_S3", "http://localhost:9000")
SRC, DST = "src-bucket", "dst-bucket"


def main() -> None:
    name, snapshots, files = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    codec = sys.argv[4] if len(sys.argv) > 4 else "deflate"
    s3 = boto3.client("s3", endpoint_url=ENDPOINT)
    for b in (SRC, DST):
        try:
            s3.create_bucket(Bucket=b)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass

    os.makedirs("bench/.work", exist_ok=True)
    catalog = SqlCatalog(
        "bench",
        uri=f"sqlite:///bench/.work/catalog-{name}.db",
        warehouse=f"s3://{SRC}/warehouse",
        **{
            "s3.endpoint": ENDPOINT,
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.path-style-access": "true",
            "s3.region": "us-east-1",
        },
    )
    catalog.create_namespace_if_not_exists("bench")
    ident = f"bench.{name}"
    if catalog.table_exists(ident):
        catalog.purge_table(ident)
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "part", LongType(), required=False),
        NestedField(3, "payload", StringType(), required=False),
        NestedField(4, "amount", DoubleType(), required=False),
        NestedField(5, "ts", TimestamptzType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "part"))
    table = catalog.create_table(
        ident,
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "2", "write.avro.compression-codec": codec},
    )

    import datetime as dt

    now = dt.datetime.now(dt.timezone.utc)
    for i in range(snapshots):
        n = files * 4  # 4 rows per partition -> one data file per partition
        batch = pa.table(
            {
                "id": pa.array(range(i * n, (i + 1) * n), pa.int64()),
                "part": pa.array([r % files for r in range(n)], pa.int64()),
                "payload": pa.array([f"row-{i}-{r}" for r in range(n)]),
                "amount": pa.array([r * 0.5 for r in range(n)]),
                "ts": pa.array([now] * n, pa.timestamp("us", tz="UTC")),
            }
        )
        table.append(batch)

    # Simulate the data sync: copy everything src -> dst, same keys.
    prefix = table.location().split(f"s3://{SRC}/", 1)[1] + "/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=SRC, Prefix=prefix)
    copied = 0
    for page in pages:
        for obj in page.get("Contents", []):
            s3.copy_object(
                Bucket=DST,
                Key=obj["Key"],
                CopySource={"Bucket": SRC, "Key": obj["Key"]},
            )
            copied += 1
    print(
        f"{name}: {snapshots} snapshots x {files} files, codec={codec}, copied {copied} objects"
    )
    print(f"table_location=s3://{DST}/{prefix.rstrip('/')}")


if __name__ == "__main__":
    main()
