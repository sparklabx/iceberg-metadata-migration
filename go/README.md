# iceberg-migrate (Go port)

Go 1.27 port of the Python CLI in `src/iceberg_migrate/`. It has the same flags, the same `--json` contract, the same exit codes (0 success, 1 partial, 2 fatal) and the same `_migrated/` output layout. Bottom-up write order and Glue registration semantics are also unchanged. Benchmarks are in [`../bench/REPORT.md`](../bench/REPORT.md).

```bash
just go-build      # -> go/bin/iceberg-migrate (PGO via cmd/iceberg-migrate/default.pgo)
just go-test
go/bin/iceberg-migrate --table-location s3://bucket/warehouse/db/table \
  --source-prefix s3a://old-bucket/warehouse --dest-prefix s3://bucket/warehouse
```

Endpoints come from the standard SDK variables (`AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL_GLUE`). When a custom S3 endpoint is set, path-style addressing is turned on so RustFS or MinIO work.

## Layout

| File | Python counterpart |
|---|---|
| `internal/migrate/migrate.go` | `core.py`, `discovery/`, `rewrite/engine.py`, `rewrite/graph_loader.py`, `validation/`, `writer/` |
| `internal/migrate/metadata.go` | `rewrite/metadata_rewriter.py`, `rewrite/config.py`, `s3.py`, `discovery/compression.py`, `discovery/locator.py` |
| `internal/migrate/avro.go` | `rewrite/avro_rewriter.py` and the fastavro round-trip |
| `internal/migrate/glue.go` | `catalog/glue_registrar.py` |
| `cmd/iceberg-migrate/main.go` | `cli.py`, `output/formatter.py` (plain text in place of `rich`) |

## Differences from the Python tool

- **Concurrency.** S3 GETs and PUTs and the Avro rewrites run in parallel, up to `--concurrency` at a time (default 4×GOMAXPROCS; `--concurrency 1` is serial). Writes still go layer by layer: all manifests, then all manifest lists, then `metadata.json`.
- **Avro.** [hamba/avro/v2](https://github.com/hamba/avro) parses and validates the writer schema. Records are not decoded into maps. A schema-guided walker byte-copies every subtree except the path strings it rewrites. On real manifests this is about 6× faster than hamba's generic decode/encode (see the report).
- **Iceberg Avro header metadata is preserved.** That covers `schema`, `partition-spec`, `partition-spec-id`, `format-version` and `content`, and the writer schema is kept byte-for-byte, `field-id`s included. The Python tool calls `fastavro.writer` without `metadata=`, so it drops these keys from its output.
- **metadata.json.** It is parsed with `encoding/json/v2`. Values are kept raw, so int64 snapshot ids stay exact, and keys are written in sorted order. The JSON is semantically identical to the Python output, though the bytes differ.

## Not ported

- `lambda_handler.py` (it would need `aws-lambda-go` plus a container build).
- `catalog/rest_registrar.py` and `catalog/registry.py`. `core.py` only uses Glue.
