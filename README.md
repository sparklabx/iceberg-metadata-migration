# iceberg-migrate (v2, Go)

Rewrites hardcoded paths in Apache Iceberg (v1/v2/v3) table metadata after the data has landed on S3, then registers the migrated table in AWS Glue. It works no matter how the data was copied (DataSync, rclone, `aws s3 sync`, HDFS copy, …).

The tool doesn't touch the original files. Rewritten `metadata.json`, manifest lists and manifests go to `<table>/_migrated/`, so later sync runs can safely overwrite the originals.

This is the Go port of the v1 Python tool, which lives on `main`. It takes the same flags and produces the same `--json` output, the same exit codes (0 success, 1 partial, 2 fatal) and the same output layout. On the benchmark tables it ran 8–11× faster, with 6–8× less CPU and 3–7× less memory.

## Build and run

Requires Go 1.27.

```bash
go build -pgo=auto -o bin/iceberg-migrate ./cmd/iceberg-migrate
```

```bash
go vet ./... && go test ./...
```

```bash
bin/iceberg-migrate --table-location s3://bucket/warehouse/db/table \
  --source-prefix s3a://old-bucket/warehouse --dest-prefix s3://bucket/warehouse
```

| Flag | Meaning |
|---|---|
| `--table-location` | S3 URI of the table root (required) |
| `--source-prefix` / `--dest-prefix` | Prefix to replace, and its replacement (required). The destination must be `s3://` or `s3a://`. |
| `--glue-database` / `--glue-table` | Glue names. If omitted, they come from the last two segments of `<warehouse>/<db>/<table>`. |
| `--aws-region` | Glue region. Falls back to `AWS_DEFAULT_REGION`, then `us-east-1`. |
| `--dry-run`, `--verbose`, `--json` | Plan only / print per-file path counts / print JSON to stdout and the summary to stderr |
| `--concurrency` | Maximum number of S3 requests and Avro rewrites in flight (default 4×GOMAXPROCS; 1 = serial) |

Credentials and endpoints come from the standard AWS SDK settings. For an emulator or an S3-compatible store (RustFS, MinIO, Moto), set `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL_GLUE`. When a custom S3 endpoint is set, the tool switches to path-style addressing.

## How it works

1. **Discover.** Finds the highest-versioned `metadata/*.metadata.json`; `.gz.metadata.json` is also supported.
2. **Rewrite.**
   - In `metadata.json`: `location`, `snapshots[].manifest-list`, `metadata-log[].metadata-file` and `statistics-path` are rewritten. Values are parsed with `encoding/json/v2` and kept raw, so int64 ids stay exact.
   - In each manifest list: `manifest_path`.
   - In each manifest: `data_file.file_path`, `referenced_data_file` and the deletion-vector paths.
   - Every snapshot is covered, so time travel keeps working.
3. **Validate.** Checks that `metadata.json` is well-formed and that no source prefix is left in the rewritten output.
4. **Write.** Writes to `_migrated/` in order: all manifests, then all manifest lists, then `metadata.json`. Each layer is uploaded concurrently.
5. **Register.** Creates the Glue table, or updates `metadata_location` if it already exists, using `VersionId` for optimistic locking with `SkipArchive`.

**Avro handling.** [iskorotkov/avro/v2](https://github.com/iskorotkov/avro) (maintained fork of hamba/avro) parses the writer schema. Records are not decoded: a schema-guided walker copies everything byte-for-byte except the path strings it rewrites. The writer schema (including `field-id`s), the codec (null/deflate/snappy/zstandard) and Iceberg's header metadata (`schema`, `partition-spec`, `format-version`, `content`, …) are kept unchanged.

## Layout

```
cmd/iceberg-migrate/   CLI (flags, human and JSON output) + default.pgo
internal/migrate/      migrate.go   discovery, rewrite, validation, writes
                       metadata.go  metadata.json rewrite, path helpers
                       avro.go      Avro container transcoder
                       glue.go      Glue create/update
```

Not ported from v1: the Lambda entry point and the REST catalog registrar.
