"""In-process CPU baseline: the Python tool's own Avro rewrite over a directory
of manifests (same work as go/internal/migrate BenchmarkRewriteAvro)."""

import glob
import sys
import time

from iceberg_migrate.discovery.reader import load_avro_with_schema
from iceberg_migrate.rewrite.avro_rewriter import (
    rewrite_manifest_list_records,
    rewrite_manifest_records,
)
from iceberg_migrate.rewrite.config import RewriteConfig
from iceberg_migrate.rewrite.engine import RewriteEngine

cfg = RewriteConfig(
    src_prefix="s3://src-bucket/warehouse", dst_prefix="s3://dst-bucket/warehouse"
)
files = [(p, open(p, "rb").read()) for p in sorted(glob.glob(sys.argv[1] + "/*.avro"))]
runs = int(sys.argv[2]) if len(sys.argv) > 2 else 5
times = []
for _ in range(runs):
    t0 = time.process_time()
    for path, data in files:
        schema, records, codec = load_avro_with_schema(data)
        fn = (
            rewrite_manifest_list_records
            if "/snap-" in path
            else rewrite_manifest_records
        )
        RewriteEngine._serialize_avro(schema, fn(records, cfg), codec)
    times.append(time.process_time() - t0)
print(
    f"fastavro: {len(files)} files, {sum(len(d) for _, d in files) / 1e6:.1f} MB, "
    f"best {min(times) * 1000:.0f} ms/op CPU"
)
