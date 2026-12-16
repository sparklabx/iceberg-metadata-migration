# Performance report: Python vs Go port of `iceberg-migrate`

**TL;DR**
- The Go port runs a full migration **8.3–11.5× faster** wall-clock than the Python tool.
- It uses **6.5–8× less CPU** and **3–7× less memory**.
- Its output is equivalent, record for record, on every table tested.
- The bigger the table, the larger the gap: 8.1 s becomes 0.71 s on the 300-snapshot table.

## Setup

| | |
|---|---|
| S3 | [RustFS](https://github.com/rustfs/rustfs) 1.0.7 (`rustfs/rustfs:latest`), local Docker |
| AWS (Glue) | [Moto server](https://github.com/getmoto/moto) 5.2.7 (`motoserver/moto:latest`), the free AWS emulator that implements the Glue Data Catalog API, local Docker |
| Host | 4 vCPU Intel Xeon @ 2.30 GHz, 15 GB RAM, Linux |
| Python | CPython 3.13, pyiceberg 0.11.1, fastavro 1.12.1, boto3 (the tool exactly as on `main`) |
| Go | Go 1.27.2, Green Tea GC (default), `encoding/json/v2`, PGO, aws-sdk-go-v2, hamba/avro/v2 2.31 |

Both tools get their endpoints only from the standard variables (`AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL_GLUE`; see `bench/env.sh`). Neither was patched for the emulators.

**Tables.** `bench/seed.py` writes real Iceberg v2 tables with pyiceberg under `s3://src-bucket/warehouse`. It appends one snapshot at a time, one data file per partition. Then it server-side copies everything to `s3://dst-bucket/warehouse`, which reproduces the "data synced, paths stale" state the tool is built for. A fast-append table with *N* snapshots holds *N* manifest lists, *N* manifests and *N(N+1)/2* manifest-list entries.

| table | snapshots × files | Avro codec | files rewritten | manifest-list entries | data-file entries |
|---|---|---|---|---|---|
| small | 10 × 10 | deflate | 21 | 55 | 100 |
| medium | 100 × 20 | deflate | 201 | 5,050 | 2,000 |
| medium_null | 100 × 20 | null | 201 | 5,050 | 2,000 |
| medium_zstd | 100 × 20 | zstandard | 201 | 5,050 | 2,000 |
| large | 300 × 50 | deflate | 601 | 45,150 | 15,000 |

**Method.** `bench/run.py` times a full CLI run: discover, rewrite, validate, write `_migrated/`, then register or update the Glue table. Every run is a fresh process. Each variant gets one warm-up run, then 5 measured runs interleaved round-robin across variants. The tables show medians.

- **Wall** is measured from process spawn to exit.
- **Internal** is the tool's own `duration_seconds`, which excludes interpreter and runtime start-up.
- **CPU** and **peak RSS** come from `wait4` rusage.

## Correctness first

`bench/compare.py` runs both CLIs on the same table and downloads each `_migrated/` tree. It checks that both produce the same set of files, that every `metadata.json` parses to identical JSON, and that every Avro file has the same writer schema, the same codec and the same decoded records (via fastavro). It then loads the Go output with pyiceberg `StaticTable` and scans it.

| table | files compared | result | rows scanned from Go output |
|---|---|---|---|
| small | 21 | identical | 400 |
| medium | 201 | identical | 8,000 |
| medium_null | 201 | identical | 8,000 |
| medium_zstd | 201 | identical | 8,000 |
| large | 601 | identical | 60,000 |

The Go unit tests (`just go-test`) cover the four Avro codecs, nullable unions, nested records, values that must *not* be rewritten (map entries, non-matching prefixes), int64 ids beyond float64 precision, gzip metadata, and the parsing helpers.

## Results

### End to end (`go` = shipped binary)

| table | Python | Go | speed-up | Python CPU | Go CPU | Python RSS | Go RSS |
|---|---|---|---|---|---|---|---|
| small | 770 ms | 82 ms | **9.3×** | 587 ms | 68 ms | 77 MB | 23 MB |
| medium | 2,235 ms | 253 ms | **8.8×** | 1,491 ms | 230 ms | 113 MB | 35 MB |
| medium_null | 2,179 ms | 263 ms | **8.3×** | 1,448 ms | 198 ms | 115 MB | 26 MB |
| medium_zstd | 2,218 ms | 261 ms | **8.5×** | 1,489 ms | 218 ms | 114 MB | 28 MB |
| large | 8,133 ms | 707 ms | **11.5×** | 5,927 ms | 743 ms | 394 MB | 54 MB |

Python's start-up (imports of pyiceberg, pydantic, boto3 and rich) is about 430 ms per invocation. The `internal` column removes it: small 338 ms vs 77 ms, large 7,706 ms vs 701 ms. That still leaves Go **4.4–11×** ahead. For a one-table run, start-up matters. For a batch over hundreds of tables, the internal number is the better guide.

### Where the speed comes from (variants of the Go port)

| table | Python | go-serial `--concurrency 1` | go-hamba-generic | go (no PGO) | **go** |
|---|---|---|---|---|---|
| small | 770 ms | 131 ms | 105 ms | 73 ms | 82 ms |
| medium | 2,235 ms | 798 ms | 532 ms | 248 ms | 253 ms |
| medium_null | 2,179 ms | 776 ms | 378 ms | 251 ms | 263 ms |
| medium_zstd | 2,218 ms | 809 ms | 616 ms | 260 ms | 261 ms |
| large | 8,133 ms | 2,477 ms | 1,536 ms | 754 ms | 707 ms |

1. **Language and runtime alone** (`go-serial`, which does the same sequential S3 calls as Python) give **2.7–3.3×**, plus 6× less CPU. Run serially, the tool spends most of its time waiting on S3 round-trips.
2. **Concurrent S3 I/O and rewrites** (`--concurrency`, default 16 on this host) are worth another **~3×**. Write order stays bottom-up by layer: manifests, then manifest lists, then `metadata.json`.
3. **The Avro strategy matters about 2×.** `go-hamba-generic` decodes every record into `map[string]any` with hamba/avro and re-encodes it, which is what the Python tool does with fastavro. The shipped build uses hamba to parse the schema, then a schema-guided walker byte-copies everything except the path strings it rewrites. Using the same rewrite and the same concurrency, the generic version burns 2.3–6.4× more CPU (3.5 s vs 0.74 s on `large`).
4. **PGO** is within noise end to end: ±5%, mixed sign. On the CPU-bound microbenchmark below it gave about 8%. The workload is I/O-bound, so this is expected. The profile ships because it costs nothing.

### Avro rewrite alone (CPU, single thread)

These numbers are for all 600 manifest and manifest-list files of `large` (7.7 MB, deflate), rewritten in-process with no I/O. Python: `bench/micro_fastavro.py`. Go: `BenchmarkRewriteAvro`.

| implementation | time / pass | allocations / pass |
|---|---|---|
| Python, fastavro (the tool's own code path) | 2,486 ms | n/a |
| Go, hamba/avro generic decode/encode | 1,528 ms | 11.0 M allocs, 2.3 GB |
| … one block per file (`WithBlockLength`) | 1,429 ms | 11.0 M allocs, 2.0 GB |
| Go, hamba schema + walker (first cut) | 558 ms | 2.4 M allocs |
| … schema memoised by text | 323 ms | 233 k allocs, 629 MB |
| … pooled deflate readers (**shipped**) | **233 ms** | 198 k allocs, 93 MB |

## Findings in the Python tool (not fixed here, reported only)

1. **Iceberg Avro header metadata is dropped.** `RewriteEngine._serialize_avro` calls `fastavro.writer(buf, schema, records, codec=codec)` without `metadata=`. The rewritten manifests therefore lose `schema`, `partition-spec`, `partition-spec-id`, `format-version` and `content`. pyiceberg and Athena cope, but Iceberg Java's `ManifestReader` reads the partition spec from those keys. The Go port keeps them, and `compare.py` asserts that.
2. **The residual-prefix validation and `paths_rewritten` scan compressed bytes.** For deflate and zstd files they count matches in compressed output, so the safety check cannot see a leftover source path inside a compressed block. The count is also arbitrary: it differs between Python and Go (for example 221 vs 205 on `medium_zstd`) only because the two compressors produce different bytes. On uncompressed files the counts agree exactly (7,251 = 7,251). The Go port mirrors this behaviour so the outputs stay comparable.
3. **Manifest-count validation compares the rewritten graph with itself.** `core.py` passes `result.graph` as `original_graph`, so that check can never fail.

## Reproduce

```bash
just bench-up     # RustFS :9000 + Moto :5000
just bench        # seed 5 tables, equivalence check, benchmark -> bench/results/raw/*.json
just bench-down
```
