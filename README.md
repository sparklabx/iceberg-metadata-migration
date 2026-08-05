<h1 align="center">iceberg-migrate</h1>

<p align="center">
  <strong>Rewrite Apache Iceberg metadata paths after a data migration — without a JVM.</strong>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-F59E0B?style=flat-square" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/python-%E2%89%A53.10-3776AB?style=flat-square" alt="Python ≥3.10">
  <img src="https://img.shields.io/badge/JVM-not_required-2BB3A3?style=flat-square" alt="No JVM required">
  <img src="https://img.shields.io/badge/Iceberg-v1_%C2%B7_v2_%C2%B7_v3-5AA9FF?style=flat-square" alt="Iceberg v1 v2 v3">
  <img src="https://img.shields.io/badge/verified-Athena_%C2%B7_Glue_%C2%B7_EMR-22D3EE?style=flat-square" alt="Verified on Athena, Glue, EMR">
  <img src="https://img.shields.io/badge/PRs-welcome-B98CF0?style=flat-square" alt="PRs welcome">
</p>

A pure-Python CLI that fixes stale paths in Iceberg table metadata after data has landed on AWS S3. Runs in seconds, not minutes. No Spark cluster. No JVM. Drop it into any post-sync pipeline.

<p align="center">
  <img src="docs/architecture.png" width="900" alt="iceberg-migrate flow: source catalogs → S3 (stale metadata) → iceberg-migrate (discover, rewrite, validate, write, register) → Glue Catalog → Athena / Glue / EMR">
</p>

---

## The Problem

You move Iceberg table data to AWS S3 — via DataSync, rclone, `aws s3 sync`, or any other tool. The data files are there. But the metadata still contains the old source paths:

```
s3a://on-prem-minio/warehouse/db/events  ← stale
hdfs://namenode:8020/warehouse/db/events ← stale
/mnt/nas/iceberg/warehouse/db/events     ← stale
```

Athena, Glue, and EMR refuse to read the table. The metadata needs updating.

## The Solution

```bash
iceberg-migrate migrate \
  --table-location  s3://my-bucket/warehouse/db/events \
  --source-prefix   s3a://on-prem-minio/warehouse \
  --dest-prefix     s3://my-bucket/warehouse
```

That's it. The tool reads the Iceberg metadata tree, rewrites every path-bearing field, writes migrated copies to `_migrated/`, and registers the table in AWS Glue Catalog — all without touching the original files.

Two entry points share one migration core: the **CLI** above, and an **AWS Lambda** for Airflow/orchestrator integration (see [docs/LAMBDA.md](docs/LAMBDA.md)).

---

## Why Not Just Use Spark?

| | iceberg-migrate | Spark job |
|---|---|---|
| Runtime | **~3 seconds** | ~5 minutes (cluster warmup) |
| Dependencies | **Python + boto3** | JVM, Spark, cluster or serverless |
| Infrastructure | **None** | EMR, Glue ETL, or local Spark |
| Runs in CI/CD | **Yes** | Painful |
| Source path format | **Any** (`s3a://`, `hdfs://`, local) | S3 only (typically) |

The tool rewrites *metadata files* — JSON and Avro, typically a few kilobytes. There is no reason to spin up a cluster for this.

---

## Verified Query Engines

Migrated tables have been end-to-end tested against three AWS query engines:

| Engine | Test type | Result |
|--------|-----------|--------|
| **Amazon Athena** | SQL queries via Athena API | ✅ 7 tests passing |
| **AWS Glue ETL 5.1** | PySpark jobs via Glue Data Catalog | ✅ 3 tests passing |
| **EMR Serverless 7.12.0** | PySpark jobs via Iceberg Glue catalog | ✅ 3 tests passing |

Every migrated table is readable for `SELECT`, `JOIN`, and cross-table joins.

---

## Source Catalog Compatibility

The tool is source-agnostic. It handles whatever the source catalog wrote:

| Source | Metadata format | Avro codec | Status |
|--------|----------------|------------|--------|
| Lakekeeper (Rust) | Gzip-compressed `.gz.metadata.json` | `deflate` | ✅ |
| PyIceberg SQL / SQLite | Plain JSON | `deflate` | ✅ |
| Hive Metastore (HMS) | Plain JSON | `deflate` | ✅ |
| Java catalogs (Glue, Nessie, Polaris, etc.) | Plain JSON | `deflate` | ✅ |
| Hadoop filesystem | Plain JSON | any | ✅ |

Compression is detected from the filename extension, not file magic bytes. Avro codec is preserved exactly on round-trip — the tool never silently recompresses or decompresses Avro manifests.

---

## Iceberg Version Support

| Format version | Supported | Notes |
|----------------|-----------|-------|
| v1 | ✅ | Original format |
| v2 | ✅ | Row-level deletes (position + equality) |
| v3 | ✅ | Deletion vectors, `referenced_data_file` |
| v4+ | ❌ | Rejected with a clear error — prevents silent corruption |

---

## Installation

```bash
# From source (uv)
uv sync

# Or pip
pip install .
```

**Runtime requirements:** Python ≥ 3.10, AWS credentials with S3 + Glue access.

---

## Usage

### Migrate a table

```bash
iceberg-migrate migrate \
  --table-location  s3://my-bucket/warehouse/db/events \
  --source-prefix   s3a://old-minio/warehouse \
  --dest-prefix     s3://my-bucket/warehouse
```

### Dry run first

```bash
iceberg-migrate migrate \
  --table-location  s3://my-bucket/warehouse/db/events \
  --source-prefix   s3a://old-minio/warehouse \
  --dest-prefix     s3://my-bucket/warehouse \
  --dry-run --verbose
```

### HDFS source

```bash
iceberg-migrate migrate \
  --table-location  s3://my-bucket/warehouse/db/events \
  --source-prefix   hdfs://namenode:8020/warehouse \
  --dest-prefix     s3://my-bucket/warehouse
```

### JSON output for scripting

```bash
iceberg-migrate migrate ... --json 2>/dev/null | jq .status
```

### All options

```
--table-location   S3 URI of the Iceberg table root        [required]
--source-prefix    Original path prefix to replace         [required]
--dest-prefix      New S3 path prefix                      [required]
--dry-run          Show planned changes, no writes
--verbose          Print per-file substitution counts
--glue-database    Override Glue database name
--glue-table       Override Glue table name
--json             Emit JSON to stdout, summary to stderr
--aws-region       AWS region for Glue (default: env)
```

### Lambda (Airflow / orchestrator)

Invoke synchronously with a JSON payload whose keys mirror the CLI flags in `snake_case`:

```json
{
  "table_location": "s3://my-bucket/warehouse/db/events",
  "source_prefix":  "s3a://on-prem-minio/warehouse",
  "dest_prefix":    "s3://my-bucket/warehouse"
}
```

Returns `{"status": "success", ...}` on success; raises (Lambda `FunctionError`) on any failure so the orchestrator can retry. See [docs/LAMBDA.md](docs/LAMBDA.md) for the full contract, IAM requirements, and VPC/endpoint prerequisites.

---

## What Happens Under the Hood

```
S3 (original metadata)
  │
  ▼ Discovery
    Finds latest metadata.json, decompresses if .gz,
    loads manifest lists + manifests, captures Avro codec per file
  │
  ▼ Full graph loading
    Loads ALL snapshots — not just the current one.
    Historical snapshots reference old paths too.
  │
  ▼ Format-version gate
    Rejects format-version >= 4 before any writes.
  │
  ▼ Path rewriting
    metadata.json   → location, snapshot manifest-list paths
    manifest lists  → manifest_path records
    manifests       → file_path, referenced_data_file, deletion vectors
  │
  ▼ Validation
    Structural check + residual prefix scan + manifest count match
  │
  ▼ Write (bottom-up)
    manifests first → manifest lists → metadata.json last
    Writes to _migrated/ — originals untouched
    Strips .gz from output keys (Athena reads extension, not magic bytes)
  │
  ▼ Glue registration
    Creates or updates Glue table with table_type=ICEBERG,
    metadata_location pointing to _migrated/
```

**Non-destructive by design.** Migrated metadata lives in `_migrated/` alongside the original. Sync tools can overwrite the original metadata on the next run without affecting the migrated copy.

---

## Project Layout

```
src/iceberg_migrate/
├── cli.py                   # Typer CLI entry point
├── core.py                  # Shared migration orchestration (CLI + Lambda)
├── lambda_handler.py        # Lambda entry point (thin adapter over core.py)
├── discovery/               # Locate, decompress, parse metadata from S3
├── rewrite/                 # Rewrite paths in JSON + Avro
├── validation/              # Pre-write structural + residual-prefix checks
├── writer/                  # Bottom-up S3 writer
├── catalog/                 # Pluggable catalog registration (Glue, REST)
└── output/                  # Rich human + JSON output
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the module-by-module design and [docs/adr/](docs/adr/) for the decisions behind it.

---

## Development

```bash
just test           # Unit tests (fast, no Docker)
just check          # Lint + types + unit tests
```

Tests use `moto` to mock S3 and Glue — no AWS account or cluster required.

---

## Contributing

Contributions are welcome — issues, PRs, and discussions all help. Please run `just check` before opening a PR. For anything non-trivial, open an issue first so we can agree on the approach.

---

## License

[MIT](LICENSE) © SparkLabX
