#!/usr/bin/env python3
"""
Deterministic 20M-row analytical dataset generator using DuckDB 2.0.
Generates:
  - 8 ZSTD-compressed Parquet shards (events/part_00.parquet .. part_07.parquet, 2.5M rows each, sorted by ts)
  - tenants/tenants.parquet (50,000 rows dimension table)
  - CSV exports for PostgreSQL 19 COPY ingestion
"""
import argparse
import json
import os
import time
import duckdb


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--out-dir", default="/tmp/athenaduckbench/data")
    parser.add_argument("--export-csv", action="store_true", help="Also write CSV files for PostgreSQL COPY")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    total_rows = int(cfg["dataset"]["events_rows"])
    shards = int(cfg["dataset"]["shards"])
    tenants_rows = int(cfg["dataset"]["tenants_rows"])
    row_group_size = int(cfg["dataset"]["row_group_size"])
    rows_per_shard = total_rows // shards

    events_dir = os.path.join(args.out_dir, "events")
    tenants_dir = os.path.join(args.out_dir, "tenants")
    csv_dir = os.path.join(args.out_dir, "csv")
    os.makedirs(events_dir, exist_ok=True)
    os.makedirs(tenants_dir, exist_ok=True)
    if args.export_csv:
        os.makedirs(csv_dir, exist_ok=True)

    con = duckdb.connect()
    con.execute("SET threads = 4;")

    t0 = time.perf_counter()
    tenants_parquet = os.path.join(tenants_dir, "tenants.parquet")
    con.execute(f"""
        COPY (
            SELECT
                CAST(i AS INTEGER) AS tenant_id,
                CASE (i % 10)
                    WHEN 0 THEN 'enterprise'
                    WHEN 1 THEN 'team'
                    WHEN 2 THEN 'team'
                    WHEN 3 THEN 'pro'
                    WHEN 4 THEN 'pro'
                    WHEN 5 THEN 'pro'
                    ELSE 'free'
                END AS plan,
                CASE (i % 8)
                    WHEN 0 THEN 'fintech'
                    WHEN 1 THEN 'saas'
                    WHEN 2 THEN 'ecommerce'
                    WHEN 3 THEN 'healthcare'
                    WHEN 4 THEN 'gaming'
                    WHEN 5 THEN 'logistics'
                    WHEN 6 THEN 'media'
                    ELSE 'devtools'
                END AS industry,
                CASE (i % 6)
                    WHEN 0 THEN 'US'
                    WHEN 1 THEN 'DE'
                    WHEN 2 THEN 'JP'
                    WHEN 3 THEN 'GB'
                    WHEN 4 THEN 'FR'
                    ELSE 'CA'
                END AS country
            FROM range(1, {tenants_rows + 1}) AS t(i)
        ) TO '{tenants_parquet}' (FORMAT PARQUET, PARQUET_VERSION V1, COMPRESSION ZSTD);
    """)
    if args.export_csv:
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{tenants_parquet}')) "
            f"TO '{os.path.join(csv_dir, 'tenants.csv')}' (FORMAT CSV, HEADER false);"
        )

    # Generate 8 time-ordered Parquet shards spanning 2026-11-01 00:00:00 .. 2026-11-30 23:59:59 (2,592,000 seconds)
    for shard in range(shards):
        start_id = shard * rows_per_shard + 1
        end_id = (shard + 1) * rows_per_shard + 1
        out_file = os.path.join(events_dir, f"part_{shard:02d}.parquet")
        con.execute(f"""
            COPY (
                WITH base AS (
                    SELECT
                        i AS event_id,
                        hash(i) AS h1,
                        hash(i + 1000000000) AS h2
                    FROM range({start_id}, {end_id}) AS r(i)
                )
                SELECT
                    CAST(event_id AS BIGINT) AS event_id,
                    CAST(
                        TIMESTAMP '2026-11-01 00:00:00'
                        + to_microseconds(CAST(((event_id - 1) * 2592000000000.0) / {total_rows} AS BIGINT))
                        AS TIMESTAMP_MS
                    ) AS ts,
                    CAST(
                        CASE
                            WHEN (h1 % 100) < 45 THEN 1 + (h2 % 500)
                            ELSE 1 + (h2 % {tenants_rows})
                        END AS INTEGER
                    ) AS tenant_id,
                    CASE (h1 % 12)
                        WHEN 0 THEN 'api-gateway'
                        WHEN 1 THEN 'llm-router'
                        WHEN 2 THEN 'auth-service'
                        WHEN 3 THEN 'billing-engine'
                        WHEN 4 THEN 'vector-search'
                        WHEN 5 THEN 'webhook-dispatcher'
                        WHEN 6 THEN 'checkout-core'
                        WHEN 7 THEN 'audit-logger'
                        WHEN 8 THEN 'media-pipeline'
                        WHEN 9 THEN 'feature-store'
                        WHEN 10 THEN 'fraud-scorer'
                        ELSE 'notification-hub'
                    END AS service,
                    CASE (h2 % 8)
                        WHEN 0 THEN 'us-east-1'
                        WHEN 1 THEN 'us-west-2'
                        WHEN 2 THEN 'eu-central-1'
                        WHEN 3 THEN 'eu-west-1'
                        WHEN 4 THEN 'ap-northeast-1'
                        WHEN 5 THEN 'ap-southeast-1'
                        WHEN 6 THEN 'sa-east-1'
                        ELSE 'ca-central-1'
                    END AS region,
                    CAST(
                        CASE
                            WHEN (h1 % 100) < 82 THEN 200
                            WHEN (h1 % 100) < 90 THEN 201
                            WHEN (h1 % 100) < 95 THEN 400
                            WHEN (h1 % 100) < 97 THEN 429
                            WHEN (h1 % 100) < 99 THEN 500
                            ELSE 503
                        END AS INTEGER
                    ) AS status_code,
                    ROUND(4.5 + ((h2 % 4000) / 10.0) + CASE WHEN (h1 % 100) >= 97 THEN 850.0 ELSE 0.0 END, 2) AS latency_ms,
                    CAST(64 + (h1 % 4096) AS INTEGER) AS tokens_used,
                    ROUND(0.0002 + ((h1 % 4096) * 0.000015), 6) AS cost_usd,
                    concat(
                        '{{"model":"',
                        CASE (h2 % 5)
                            WHEN 0 THEN 'qwen3-32b'
                            WHEN 1 THEN 'claude-sonnet'
                            WHEN 2 THEN 'gpt-mini'
                            WHEN 3 THEN 'gemini-flash'
                            ELSE 'embed-v3'
                        END,
                        '","cache_hit":',
                        CASE WHEN (h1 % 3) = 0 THEN 'true' ELSE 'false' END,
                        ',"step":',
                        CAST(1 + (h2 % 6) AS VARCHAR),
                        '}}'
                    ) AS payload
                FROM base
            ) TO '{out_file}' (FORMAT PARQUET, PARQUET_VERSION V1, COMPRESSION ZSTD, ROW_GROUP_SIZE {row_group_size});
        """)
        print(f"Generated shard {shard + 1}/{shards}: {out_file} ({os.path.getsize(out_file) / (1024 * 1024):.1f} MiB)")

    if args.export_csv:
        events_csv = os.path.join(csv_dir, "events.csv")
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{events_dir}/*.parquet')) "
            f"TO '{events_csv}' (FORMAT CSV, HEADER false);"
        )
        print(f"Exported CSV: {events_csv} ({os.path.getsize(events_csv) / (1024 * 1024):.1f} MiB)")

    parquet_bytes = sum(
        os.path.getsize(os.path.join(events_dir, fn)) for fn in os.listdir(events_dir) if fn.endswith(".parquet")
    )
    elapsed = time.perf_counter() - t0
    print(f"Done in {elapsed:.2f}s — Total events Parquet size: {parquet_bytes / (1024 * 1024):.2f} MiB ({parquet_bytes} bytes)")


if __name__ == "__main__":
    main()
