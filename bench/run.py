"""Python vs Go end-to-end benchmark against RustFS (S3) + Moto (Glue).

Each variant is a fresh CLI process doing the full migration (discover, rewrite,
validate, write _migrated/, register in Glue). Wall time, CPU time and peak RSS
come from os.wait4 rusage; "internal" is the tool's own duration_seconds
(excludes interpreter/runtime start-up).

Usage: python bench/run.py RUNS TABLE [TABLE...]   -> bench/results/raw/<table>.json
"""

import json
import os
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VARIANTS = {
    "python": [f"{ROOT}/.venv/bin/iceberg-migrate"],
    "go": [f"{ROOT}/go/bin/iceberg-migrate"],
    "go-serial": [f"{ROOT}/go/bin/iceberg-migrate", "--concurrency", "1"],
    "go-nopgo": [f"{ROOT}/go/bin/iceberg-migrate-nopgo"],
    "go-hamba-generic": [f"{ROOT}/go/bin/iceberg-migrate-hamba-generic"],
}


def run_once(cmd: list[str], table: str, glue_table: str) -> dict:
    args = cmd + [
        "--table-location",
        f"s3://dst-bucket/warehouse/bench/{table}",
        "--source-prefix",
        "s3://src-bucket/warehouse",
        "--dest-prefix",
        "s3://dst-bucket/warehouse",
        "--glue-database",
        "bench",
        "--glue-table",
        glue_table,
        "--json",
    ]
    t0 = time.perf_counter()
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    out = p.stdout.read()
    _, status, ru = os.wait4(p.pid, 0)
    wall = time.perf_counter() - t0
    p.returncode = os.waitstatus_to_exitcode(status)
    assert p.returncode == 0, (args, out)
    s = json.loads(out)
    return {
        "wall": wall,
        "internal": s["duration_seconds"],
        "cpu": ru.ru_utime + ru.ru_stime,
        "rss_mb": ru.ru_maxrss / 1024,
        "counts": s["counts"],
    }


def main() -> None:
    runs, tables = int(sys.argv[1]), sys.argv[2:]
    os.makedirs(f"{ROOT}/bench/results/raw", exist_ok=True)
    variants = {k: v for k, v in VARIANTS.items() if os.path.exists(v[0])}
    for table in tables:
        samples = {k: [] for k in variants}
        for k, cmd in variants.items():  # warm-up: page cache, Glue table exists
            run_once(cmd, table, f"{table}_{k}")
        for _ in range(runs):  # interleave variants so drift hits all equally
            for k, cmd in variants.items():
                samples[k].append(run_once(cmd, table, f"{table}_{k}"))
        res = {}
        for k, ss in samples.items():
            res[k] = {
                m: statistics.median(x[m] for x in ss)
                for m in ("wall", "internal", "cpu", "rss_mb")
            }
            res[k]["wall_min"] = min(x["wall"] for x in ss)
            res[k]["counts"] = ss[0]["counts"]
        with open(f"{ROOT}/bench/results/raw/{table}.json", "w") as f:
            json.dump({"table": table, "runs": runs, "results": res}, f, indent=2)
        py = res["python"]["wall"]
        print(
            table,
            {k: f"{v['wall']:.3f}s ({py / v['wall']:.1f}x)" for k, v in res.items()},
            flush=True,
        )


if __name__ == "__main__":
    main()
