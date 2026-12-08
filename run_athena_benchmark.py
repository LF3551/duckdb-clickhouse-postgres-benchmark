#!/usr/bin/env python3
"""
Live AWS Athena benchmark runner (ap-northeast-1 Tokyo):
Compares on the exact same S3 ZSTD Parquet dataset and Glue catalog tables:
  1. Amazon Athena Engine v3 (Trino) — $5.00 / TB scanned (10 MiB min)
  2. Amazon Athena powered by DuckDB (Preview) — $0.35 / DPU-hour (100 ms min)

Automatically cleans up temporary Athena Workgroups, Glue catalog tables/database,
and S3 bucket in a guaranteed `finally:` block so zero ongoing AWS resources remain.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import statistics
import time
import uuid
import boto3
from queries import build_queries


def run_athena_query(athena, sql: str, database: str, workgroup: str) -> dict:
    t0 = time.perf_counter()
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )["QueryExecutionId"]

    while True:
        qe = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = qe["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.25)

    wall_ms = (time.perf_counter() - t0) * 1000.0
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena query failed in {workgroup}: {qe['Status']}")

    res_rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    parsed_rows = []
    for row in res_rows[1:]:  # skip header row
        parsed_rows.append([col.get("VarCharValue", "") for col in row["Data"]])

    stats = qe.get("Statistics", {})
    return {
        "wall_ms": round(wall_ms, 2),
        "engine_ms": int(stats.get("EngineExecutionTimeInMillis", 0)),
        "total_ms": int(stats.get("TotalExecutionTimeInMillis", 0)),
        "queue_ms": int(stats.get("QueryQueueTimeInMillis", 0)),
        "preproc_ms": int(stats.get("ServicePreProcessingTimeInMillis", 0)),
        "plan_ms": int(stats.get("QueryPlanningTimeInMillis", 0)),
        "postproc_ms": int(stats.get("ServiceProcessingTimeInMillis", 0)),
        "scanned_bytes": int(stats.get("DataScannedInBytes", 0)),
        "raw_stats": stats,
        "rows": parsed_rows,
    }


def normalize_athena_rows(rows: list[list[str]]) -> list[tuple]:
    out = []
    for r in rows:
        norm = []
        for val in r:
            try:
                if "." in val:
                    norm.append(f"{float(val):.2f}")
                else:
                    norm.append(val)
            except ValueError:
                norm.append(val)
        out.append(tuple(norm))
    return out


def empty_and_delete_bucket(s3, bucket: str) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        contents = page.get("Contents", [])
        if contents:
            s3.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": obj["Key"]} for obj in contents]},
            )
    s3.delete_bucket(Bucket=bucket)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--data-dir", default="/tmp/athenaduckbench/data")
    parser.add_argument("--out", default="/tmp/athenaduckbench/results/athena_results.json")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    region = cfg["engines"]["athena_region"]
    runs = int(cfg["runs_per_query"])
    uid = uuid.uuid4().hex[:8]

    bucket = f"athena-duckdb-bench-{uid}"
    glue_db = f"athena_duckdb_bench_{uid}"
    wg_trino = f"bench_trino_v3_{uid}"
    wg_duck = f"bench_duckdb_{uid}"

    session = boto3.Session(region_name=region)
    s3 = session.client("s3")
    glue = session.client("glue")
    athena = session.client("athena")

    results = {
        "region": region,
        "versions": {},
        "s3_upload_seconds": 0.0,
        "s3_parquet_bytes": 0,
        "queries": {"athena_trino_v3": {}, "athena_duckdb": {}},
        "checksums_match_between_engines": True,
    }

    try:
        print(f"=== Provisioning temporary benchmark stack in {region} ({uid}) ===")
        create_kwargs = {"Bucket": bucket}
        if region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
        s3.create_bucket(**create_kwargs)

        # Upload Parquet shards in parallel across 8 threads
        t_up = time.perf_counter()
        upload_tasks = [(os.path.join(args.data_dir, "tenants", "tenants.parquet"), "data/tenants/tenants.parquet")]
        events_dir = os.path.join(args.data_dir, "events")
        for fn in sorted(os.listdir(events_dir)):
            if fn.endswith(".parquet"):
                upload_tasks.append((os.path.join(events_dir, fn), f"data/events/{fn}"))
        total_bytes = sum(os.path.getsize(src) for src, _ in upload_tasks)

        def _upload_one(item: tuple[str, str]) -> None:
            s3_thread = boto3.Session(region_name=region).client("s3")
            s3_thread.upload_file(item[0], bucket, item[1])

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(_upload_one, upload_tasks))
        results["s3_upload_seconds"] = round(time.perf_counter() - t_up, 2)
        results["s3_parquet_bytes"] = total_bytes
        print(f"  Uploaded {total_bytes / (1024 * 1024):.2f} MiB to s3://{bucket}/ in {results['s3_upload_seconds']}s")

        # Register Glue Database & external Parquet tables
        glue.create_database(DatabaseInput={"Name": glue_db})
        parquet_serde = {
            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "Parameters": {"serialization.format": "1"},
        }
        glue.create_table(
            DatabaseName=glue_db,
            TableInput={
                "Name": "tenants",
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "tenant_id", "Type": "int"},
                        {"Name": "plan", "Type": "string"},
                        {"Name": "industry", "Type": "string"},
                        {"Name": "country", "Type": "string"},
                    ],
                    "Location": f"s3://{bucket}/data/tenants/",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": parquet_serde,
                },
            },
        )
        glue.create_table(
            DatabaseName=glue_db,
            TableInput={
                "Name": "events",
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "event_id", "Type": "bigint"},
                        {"Name": "ts", "Type": "timestamp"},
                        {"Name": "tenant_id", "Type": "int"},
                        {"Name": "service", "Type": "string"},
                        {"Name": "region", "Type": "string"},
                        {"Name": "status_code", "Type": "int"},
                        {"Name": "latency_ms", "Type": "double"},
                        {"Name": "tokens_used", "Type": "int"},
                        {"Name": "cost_usd", "Type": "decimal(28,6)"},
                        {"Name": "payload", "Type": "string"},
                    ],
                    "Location": f"s3://{bucket}/data/events/",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": parquet_serde,
                },
            },
        )

        # Create both Workgroups
        athena.create_work_group(
            Name=wg_trino,
            Configuration={
                "EngineVersion": {"SelectedEngineVersion": "Athena engine version 3"},
                "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/results/trino/"},
                "EnforceWorkGroupConfiguration": True,
            },
        )
        athena.create_work_group(
            Name=wg_duck,
            Configuration={
                "EngineVersion": {"SelectedEngineVersion": "DuckDB"},
                "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/results/duckdb/"},
                "EnforceWorkGroupConfiguration": True,
            },
        )

        # Capture internal DuckDB version inside Athena
        ver_run = run_athena_query(athena, "SELECT version()", glue_db, wg_duck)
        results["versions"]["athena_duckdb"] = ver_run["rows"][0][0] if ver_run["rows"] else "DuckDB"
        results["versions"]["athena_trino_v3"] = "Athena engine version 3 (Trino)"
        print(f"  Athena DuckDB internal version: {results['versions']['athena_duckdb']}")

        trino_queries = build_queries("trino", "events", "tenants")
        duck_queries = build_queries("duckdb", "events", "tenants")
        ref_rows: dict[str, list[tuple]] = {}

        for label, wg, qdict in [
            ("athena_trino_v3", wg_trino, trino_queries),
            ("athena_duckdb", wg_duck, duck_queries),
        ]:
            print(f"=== Benchmarking {label} ({wg}) ===")
            for qname, sql in qdict.items():
                run_records = []
                for r_idx in range(runs):
                    rec = run_athena_query(athena, sql, glue_db, wg)
                    run_records.append(rec)
                norm = normalize_athena_rows(run_records[-1]["rows"])
                if qname not in ref_rows:
                    ref_rows[qname] = norm
                elif norm != ref_rows[qname]:
                    print(f"  [WARN] Checksum mismatch on {qname}: {norm[:2]} vs {ref_rows[qname][:2]}")
                    results["checksums_match_between_engines"] = False

                warm_engine = [r["engine_ms"] for r in run_records[1:]]
                warm_total = [r["total_ms"] for r in run_records[1:]]
                warm_wall = [r["wall_ms"] for r in run_records[1:]]
                scanned = run_records[-1]["scanned_bytes"]

                results["queries"][label][qname] = {
                    "cold_engine_ms": run_records[0]["engine_ms"],
                    "median_engine_ms": round(statistics.median(warm_engine), 2),
                    "cold_total_ms": run_records[0]["total_ms"],
                    "median_total_ms": round(statistics.median(warm_total), 2),
                    "median_client_wall_ms": round(statistics.median(warm_wall), 2),
                    "median_queue_ms": round(statistics.median([r["queue_ms"] for r in run_records[1:]]), 2),
                    "median_preproc_ms": round(statistics.median([r["preproc_ms"] for r in run_records[1:]]), 2),
                    "scanned_bytes": scanned,
                    "scanned_mib": round(scanned / (1024 * 1024), 2),
                    "all_engine_ms": [r["engine_ms"] for r in run_records],
                    "all_total_ms": [r["total_ms"] for r in run_records],
                    "sample_raw_stats": run_records[-1]["raw_stats"],
                    "sample_top_row": list(norm[0]) if norm else [],
                }
                print(
                    f"  {qname}: cold_engine={run_records[0]['engine_ms']} ms | "
                    f"med_engine={results['queries'][label][qname]['median_engine_ms']} ms | "
                    f"med_total={results['queries'][label][qname]['median_total_ms']} ms | "
                    f"scanned={results['queries'][label][qname]['scanned_mib']} MiB"
                )

        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2)
        print(f"Saved live Athena benchmark results to {args.out}")

    finally:
        print("=== Cleaning up all temporary AWS resources ===")
        for wg in (wg_trino, wg_duck):
            try:
                athena.delete_work_group(WorkGroup=wg, RecursiveDeleteOption=True)
                print(f"  Deleted workgroup: {wg}")
            except Exception as e:
                print(f"  Workgroup cleanup note ({wg}): {e}")
        try:
            glue.delete_database(Name=glue_db)
            print(f"  Deleted Glue database (and tables): {glue_db}")
        except Exception as e:
            print(f"  Glue cleanup note: {e}")
        try:
            empty_and_delete_bucket(s3, bucket)
            print(f"  Emptied and deleted S3 bucket: {bucket}")
        except Exception as e:
            print(f"  S3 cleanup note: {e}")


if __name__ == "__main__":
    main()
