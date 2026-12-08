#!/usr/bin/env python3
"""
Local analytical benchmark runner (4 vCPU / 6 GB RAM envelope):
  1. DuckDB 2.0.1 (Direct zero-copy ZSTD Parquet)
  2. DuckDB 2.0.1 (Native .duckdb storage)
  3. ClickHouse 26.11 (MergeTree, ORDER BY (ts, service, tenant_id))
  4. PostgreSQL 19.0 (Heap + BRIN index on ts, 4 parallel workers, work_mem=128MB, jit=on)
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import time
import urllib.parse
import urllib.request
import duckdb
import psycopg2
from queries import build_queries


def rows_equivalent(a: list[tuple], b: list[tuple], tol: float = 0.02) -> bool:
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False
        for va, vb in zip(ra, rb):
            if va == vb:
                continue
            try:
                if abs(float(va) - float(vb)) <= tol:
                    continue
            except ValueError:
                pass
            return False
    return True


def normalize_rows(rows) -> list[tuple]:
    out = []
    for r in rows:
        norm = []
        for val in r:
            if isinstance(val, (float,)) or type(val).__name__ == "Decimal":
                norm.append(f"{float(val):.2f}")
            else:
                norm.append(str(val))
        out.append(tuple(norm))
    return out


def measure_duckdb_subprocess(db_path: str, sql: str, threads: int, mem_limit: str) -> tuple[float, float, list]:
    """Run one DuckDB query in an isolated process under /usr/bin/time -l to capture peak RSS and latency."""
    code = f"""
import json, time, duckdb
con = duckdb.connect({db_path!r}, read_only={db_path != ':memory:'})
con.execute("SET threads = {threads};")
con.execute("SET memory_limit = '{mem_limit}';")
t0 = time.perf_counter()
rows = con.execute({sql!r}).fetchall()
dt_ms = (time.perf_counter() - t0) * 1000.0
print("BENCH_JSON:" + json.dumps({{"ms": dt_ms, "rows": [[str(x) if not isinstance(x, (int, float)) else x for x in r] for r in rows]}}))
"""
    cmd = ["/usr/bin/time", "-l", os.sys.executable, "-c", code]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    payload = None
    for line in res.stdout.splitlines():
        if line.startswith("BENCH_JSON:"):
            payload = json.loads(line[len("BENCH_JSON:"):])
            break
    if payload is None:
        raise RuntimeError(f"Missing BENCH_JSON output: {res.stdout}\n{res.stderr}")

    rss_bytes = 0
    m = re.search(r"(\d+)\s+maximum resident set size", res.stderr)
    if m:
        rss_bytes = int(m.group(1))
    return payload["ms"], rss_bytes / (1024 * 1024), payload["rows"]


def ch_query(sql: str, params: dict | None = None) -> str:
    q = {"user": "bench", "password": "bench_password", "database": "bench", "max_threads": "4"}
    if params:
        q.update(params)
    url = f"http://127.0.0.1:18123/?{urllib.parse.urlencode(q)}"
    req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    with urllib.request.urlopen(req, timeout=300) as resp:
        return resp.read().decode("utf-8")


def wait_for_postgres() -> None:
    for _ in range(90):
        try:
            conn = psycopg2.connect(
                host="127.0.0.1", port=55432, user="bench", password="bench_password", dbname="bench"
            )
            conn.close()
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("PostgreSQL 19 container did not become ready")


def wait_for_clickhouse() -> None:
    for _ in range(90):
        try:
            if ch_query("SELECT 1").strip() == "1":
                return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("ClickHouse 26.11 container did not become ready")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--data-dir", default="/tmp/athenaduckbench/data")
    parser.add_argument("--out", default="/tmp/athenaduckbench/results/local_results.json")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    threads = int(cfg["resources"]["cpus"])
    mem_limit = cfg["resources"]["duckdb_memory_limit"]
    runs = int(cfg["runs_per_query"])

    events_glob = os.path.join(args.data_dir, "events", "*.parquet")
    tenants_pq = os.path.join(args.data_dir, "tenants", "tenants.parquet")
    parquet_bytes = sum(
        os.path.getsize(os.path.join(args.data_dir, "events", fn))
        for fn in os.listdir(os.path.join(args.data_dir, "events"))
        if fn.endswith(".parquet")
    )

    results = {
        "versions": {},
        "storage_mib": {"raw_parquet_zstd": round(parquet_bytes / (1024 * 1024), 2)},
        "ingest_seconds": {},
        "queries": {},
        "checksums_verified": True,
    }
    reference_outputs: dict[str, list[tuple]] = {}

    # ── 1. DuckDB 2.0.1 Direct Parquet ─────────────────────────────────────────
    print("=== 1. Benchmarking DuckDB 2.0.1 (Direct Parquet) ===")
    results["versions"]["duckdb"] = duckdb.__version__
    duck_pq_queries = build_queries(
        "duckdb",
        events_ref=f"read_parquet('{events_glob}')",
        tenants_ref=f"read_parquet('{tenants_pq}')",
    )
    results["queries"]["duckdb_parquet"] = {}
    _, peak_rss_max, _ = measure_duckdb_subprocess(":memory:", "SELECT 1", threads, mem_limit)
    for qname, sql in duck_pq_queries.items():
        # Run 1 in isolated subprocess for cold + peak RSS, Runs 2..4 inside warm 4-thread connection
        cold_ms, rss_mib, cold_rows = measure_duckdb_subprocess(":memory:", sql, threads, mem_limit)
        con = duckdb.connect(":memory:")
        con.execute(f"SET threads = {threads};")
        con.execute(f"SET memory_limit = '{mem_limit}';")
        con.execute(sql).fetchall()  # warm connection buffers
        warm_times = []
        rows = None
        for _ in range(runs - 1):
            t0 = time.perf_counter()
            rows = con.execute(sql).fetchall()
            warm_times.append((time.perf_counter() - t0) * 1000.0)
        con.close()
        med_ms = round(statistics.median(warm_times), 2)
        reference_outputs[qname] = normalize_rows(rows)
        results["queries"]["duckdb_parquet"][qname] = {
            "cold_ms": round(cold_ms, 2),
            "median_ms": med_ms,
            "all_warm_ms": [round(x, 2) for x in warm_times],
            "peak_rss_mib": round(rss_mib, 1),
            "sample_top_row": list(reference_outputs[qname][0]) if reference_outputs[qname] else [],
        }
        print(f"  {qname}: cold={cold_ms:.1f} ms | median={med_ms:.1f} ms | peak_rss={rss_mib:.0f} MiB")

    # ── 2. DuckDB 2.0.1 Native .duckdb ─────────────────────────────────────────
    print("=== 2. Benchmarking DuckDB 2.0.1 (Native .duckdb) ===")
    duck_db_file = os.path.join(args.data_dir, "native_bench.duckdb")
    if os.path.exists(duck_db_file):
        os.remove(duck_db_file)
    t_ing = time.perf_counter()
    con = duckdb.connect(duck_db_file)
    con.execute(f"SET threads = {threads};")
    con.execute(f"SET memory_limit = '{mem_limit}';")
    con.execute(f"CREATE TABLE tenants AS SELECT * FROM read_parquet('{tenants_pq}');")
    con.execute(f"CREATE TABLE events AS SELECT * FROM read_parquet('{events_glob}');")
    con.execute("CHECKPOINT;")
    con.close()
    results["ingest_seconds"]["duckdb_native"] = round(time.perf_counter() - t_ing, 2)
    results["storage_mib"]["duckdb_native"] = round(os.path.getsize(duck_db_file) / (1024 * 1024), 2)
    print(
        f"  Ingested in {results['ingest_seconds']['duckdb_native']}s, "
        f"size={results['storage_mib']['duckdb_native']} MiB"
    )

    duck_native_queries = build_queries("duckdb", "events", "tenants")
    results["queries"]["duckdb_native"] = {}
    for qname, sql in duck_native_queries.items():
        cold_ms, rss_mib, _ = measure_duckdb_subprocess(duck_db_file, sql, threads, mem_limit)
        con = duckdb.connect(duck_db_file, read_only=True)
        con.execute(f"SET threads = {threads};")
        con.execute(f"SET memory_limit = '{mem_limit}';")
        con.execute(sql).fetchall()
        warm_times = []
        rows = None
        for _ in range(runs - 1):
            t0 = time.perf_counter()
            rows = con.execute(sql).fetchall()
            warm_times.append((time.perf_counter() - t0) * 1000.0)
        con.close()
        norm = normalize_rows(rows)
        if not rows_equivalent(norm, reference_outputs[qname]):
            print(f"  [WARN] Checksum mismatch on {qname}: {norm[:2]} vs {reference_outputs[qname][:2]}")
            results["checksums_verified"] = False
        med_ms = round(statistics.median(warm_times), 2)
        results["queries"]["duckdb_native"][qname] = {
            "cold_ms": round(cold_ms, 2),
            "median_ms": med_ms,
            "all_warm_ms": [round(x, 2) for x in warm_times],
            "peak_rss_mib": round(rss_mib, 1),
        }
        print(f"  {qname}: cold={cold_ms:.1f} ms | median={med_ms:.1f} ms | peak_rss={rss_mib:.0f} MiB")

    # ── 3. ClickHouse 26.11 (isolated 4 vCPU / 6 GB RAM container) ────────────
    repo_dir = os.path.dirname(os.path.abspath(__file__))
    env_compose = {**os.environ, "BENCH_DATA_DIR": os.path.abspath(args.data_dir)}
    subprocess.run(["docker", "compose", "down", "-v"], cwd=repo_dir, env=env_compose, check=False)
    subprocess.run(["docker", "compose", "up", "-d", "clickhouse26"], cwd=repo_dir, env=env_compose, check=True)
    wait_for_clickhouse()

    print("=== 3. Benchmarking ClickHouse 26.11 ===")
    results["versions"]["clickhouse"] = ch_query("SELECT version()").strip()
    ch_query("DROP TABLE IF EXISTS events")
    ch_query("DROP TABLE IF EXISTS tenants")
    ch_query("""
        CREATE TABLE tenants (
            tenant_id Int32,
            plan LowCardinality(String),
            industry LowCardinality(String),
            country LowCardinality(String)
        ) ENGINE = MergeTree ORDER BY tenant_id
    """)
    ch_query("""
        CREATE TABLE events (
            event_id Int64,
            ts DateTime64(6),
            tenant_id Int32,
            service LowCardinality(String),
            region LowCardinality(String),
            status_code Int32,
            latency_ms Float64,
            tokens_used Int32,
            cost_usd Float64,
            payload String
        ) ENGINE = MergeTree ORDER BY (ts, service, tenant_id)
    """)
    t_ch = time.perf_counter()
    ch_query("INSERT INTO tenants SELECT * FROM file('benchdata/tenants/tenants.parquet', Parquet)")
    ch_query("INSERT INTO events SELECT * FROM file('benchdata/events/*.parquet', Parquet)")
    ch_query("OPTIMIZE TABLE events FINAL")
    results["ingest_seconds"]["clickhouse"] = round(time.perf_counter() - t_ch, 2)
    ch_bytes = int(
        ch_query(
            "SELECT sum(bytes_on_disk) FROM system.parts WHERE database='bench' AND table IN ('events','tenants') AND active"
        ).strip()
    )
    results["storage_mib"]["clickhouse_mergetree"] = round(ch_bytes / (1024 * 1024), 2)
    print(
        f"  Ingested in {results['ingest_seconds']['clickhouse']}s, "
        f"size={results['storage_mib']['clickhouse_mergetree']} MiB"
    )

    ch_queries = build_queries("clickhouse", "events", "tenants")
    results["queries"]["clickhouse"] = {}
    for qname, sql in ch_queries.items():
        all_times = []
        rows_parsed = []
        for r_idx in range(runs):
            qid = f"ch_{qname}_{r_idx}_{int(time.time() * 1000)}"
            t0 = time.perf_counter()
            raw = ch_query(sql + " FORMAT JSONCompact", params={"query_id": qid})
            dt_ms = (time.perf_counter() - t0) * 1000.0
            all_times.append(dt_ms)
            rows_parsed = json.loads(raw)["data"]
        ch_query("SYSTEM FLUSH LOGS")
        mem_raw = ch_query(
            f"SELECT max(memory_usage) FROM system.query_log WHERE type='QueryFinish' AND query_id LIKE 'ch_{qname}_%'"
        ).strip()
        peak_mem_mib = round(int(mem_raw or "0") / (1024 * 1024), 1)
        norm = normalize_rows(rows_parsed)
        if not rows_equivalent(norm, reference_outputs[qname]):
            print(f"  [WARN] ClickHouse mismatch on {qname}: {norm[:2]} vs {reference_outputs[qname][:2]}")
            results["checksums_verified"] = False
        med_ms = round(statistics.median(all_times[1:]), 2)
        results["queries"]["clickhouse"][qname] = {
            "cold_ms": round(all_times[0], 2),
            "median_ms": med_ms,
            "all_warm_ms": [round(x, 2) for x in all_times[1:]],
            "peak_query_mem_mib": peak_mem_mib,
        }
        print(f"  {qname}: cold={all_times[0]:.1f} ms | median={med_ms:.1f} ms | peak_mem={peak_mem_mib:.1f} MiB")

    # Stop ClickHouse before starting PostgreSQL 19 so each gets an isolated 4 vCPU / 6 GB RAM quota
    subprocess.run(["docker", "compose", "down", "-v"], cwd=repo_dir, env=env_compose, check=True)
    subprocess.run(["docker", "compose", "up", "-d", "postgres19"], cwd=repo_dir, env=env_compose, check=True)
    wait_for_postgres()

    # ── 4. PostgreSQL 19.0 ─────────────────────────────────────────────────────
    print("=== 4. Benchmarking PostgreSQL 19.0 ===")
    pg = psycopg2.connect(host="127.0.0.1", port=55432, user="bench", password="bench_password", dbname="bench")
    pg.autocommit = True
    cur = pg.cursor()
    cur.execute("SELECT version();")
    results["versions"]["postgres"] = cur.fetchone()[0].split(",")[0]

    cur.execute("DROP TABLE IF EXISTS events;")
    cur.execute("DROP TABLE IF EXISTS tenants;")
    cur.execute("""
        CREATE TABLE tenants (
            tenant_id INTEGER PRIMARY KEY,
            plan TEXT NOT NULL,
            industry TEXT NOT NULL,
            country TEXT NOT NULL
        );
    """)
    cur.execute("""
        CREATE TABLE events (
            event_id BIGINT NOT NULL,
            ts TIMESTAMP NOT NULL,
            tenant_id INTEGER NOT NULL,
            service TEXT NOT NULL,
            region TEXT NOT NULL,
            status_code INTEGER NOT NULL,
            latency_ms DOUBLE PRECISION NOT NULL,
            tokens_used INTEGER NOT NULL,
            cost_usd DOUBLE PRECISION NOT NULL,
            payload TEXT NOT NULL
        );
    """)
    t_pg = time.perf_counter()
    cur.execute("COPY tenants FROM '/benchdata/csv/tenants.csv' WITH (FORMAT csv);")
    cur.execute("COPY events FROM '/benchdata/csv/events.csv' WITH (FORMAT csv);")
    cur.execute("CREATE INDEX events_ts_brin_idx ON events USING brin (ts);")
    cur.execute("VACUUM ANALYZE tenants;")
    cur.execute("VACUUM ANALYZE events;")
    results["ingest_seconds"]["postgres19"] = round(time.perf_counter() - t_pg, 2)
    cur.execute("SELECT pg_total_relation_size('events') + pg_total_relation_size('tenants');")
    pg_bytes = int(cur.fetchone()[0])
    results["storage_mib"]["postgres19_heap_brin"] = round(pg_bytes / (1024 * 1024), 2)
    print(
        f"  Ingested + BRIN + ANALYZE in {results['ingest_seconds']['postgres19']}s, "
        f"size={results['storage_mib']['postgres19_heap_brin']} MiB"
    )

    pg_queries = build_queries("postgres", "events", "tenants")
    results["queries"]["postgres19"] = {}
    for qname, sql in pg_queries.items():
        all_times = []
        rows = []
        for _ in range(runs):
            t0 = time.perf_counter()
            cur.execute(sql)
            rows = cur.fetchall()
            all_times.append((time.perf_counter() - t0) * 1000.0)
        norm = normalize_rows(rows)
        if not rows_equivalent(norm, reference_outputs[qname]):
            print(f"  [WARN] Postgres mismatch on {qname}: {norm[:2]} vs {reference_outputs[qname][:2]}")
            results["checksums_verified"] = False
        med_ms = round(statistics.median(all_times[1:]), 2)
        results["queries"]["postgres19"][qname] = {
            "cold_ms": round(all_times[0], 2),
            "median_ms": med_ms,
            "all_warm_ms": [round(x, 2) for x in all_times[1:]],
        }
        print(f"  {qname}: cold={all_times[0]:.1f} ms | median={med_ms:.1f} ms")

    cur.close()
    pg.close()
    subprocess.run(["docker", "compose", "down", "-v"], cwd=repo_dir, env=env_compose, check=True)

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"Saved local benchmark results to {args.out} (checksums_verified={results['checksums_verified']})")


if __name__ == "__main__":
    main()
