# DuckDB 2.0 vs. ClickHouse 26.11 vs. AWS Athena (DuckDB & Trino v3) vs. PostgreSQL 19 Benchmark

Reproducible analytical SQL benchmark comparing **six execution paths** across a deterministic **20,000,000-row** cloud & AI-agent telemetry dataset (`events` + `50,000`-row `tenants` dimension table):

1. **DuckDB 2.0.1 LTS** — direct zero-copy query over ZSTD Parquet shards (`4 threads`)
2. **DuckDB 2.0.1 LTS** — native `.duckdb` columnar storage (`4 threads`)
3. **ClickHouse 26.11** — `MergeTree` ordered by `(ts, service, tenant_id)` with `LowCardinality` dictionary columns (`4 vCPU / 6 GB RAM` container)
4. **PostgreSQL 19.0** — row heap + `BRIN` index on `ts`, `4` parallel workers (`max_parallel_workers_per_gather=3`), `work_mem=128MB`, `jit=on` (`4 vCPU / 6 GB RAM` container)
5. **Amazon Athena Engine v3 (Trino)** — serverless S3 Parquet scan via AWS Glue Data Catalog (`$5.00 / TB` scanned)
6. **Amazon Athena powered by DuckDB (Preview)** — serverless S3 Parquet execution on AWS's `v2.0-cyanoptera` DuckDB engine (`$0.35 / DPU-hour`, billed per millisecond)

Full methodology, architecture diagrams, and production cost breakdown are published in:
- **English:** [DuckDB 2.0 vs. ClickHouse, AWS Athena & PostgreSQL 19: 20M-Row Benchmark](https://www.alekseialeinikov.com/en/blog/topics/data/duckdb-2-vs-clickhouse-vs-aws-athena-vs-postgresql-benchmark)
- **Deutsch:** [DuckDB 2.0 vs. ClickHouse, AWS Athena & PostgreSQL 19: 20-Mio.-Zeilen-Benchmark](https://www.alekseialeinikov.com/de/blog/topics/data/duckdb-2-vs-clickhouse-vs-aws-athena-vs-postgresql-vergleich)

---

## Workloads (`queries.py`)

Each query runs **4 times** per engine (`Run 1` recorded as cold/first execution; `Runs 2–4` summarized by their median). Result sets are normalized and verified for mathematical equivalence across all engines.

| ID | Workload | What It Tests |
|---|---|---|
| `Q1_full_rollup` | Full 20M-row service spend & latency rollup (`3 / 10` columns) | Pure columnar projection vs. row-heap full scan |
| `Q2_selective_window` | 72-hour incident window (`status_code >= 500`) | Parquet row-group min/max pruning, ClickHouse sparse primary index, Postgres `BRIN` |
| `Q3_high_card_topk` | Top-20 highest-spend tenants across `50,000` groups | Vectorized hash aggregation at high cardinality |
| `Q4_join_rolling_7d` | Fact-dimension star `JOIN` (`20M × 50K`) + 7-day rolling window | Hash join + partitioned window function |
| `Q5_json_telemetry` | Uncached LLM cost by model extracted from `20M` JSON payloads | Semi-structured JSON extraction (`json_extract_string` / `JSONExtract*` / `jsonb`) |

---

## How to Reproduce

### 1. Setup & Generate Dataset

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Generates 8 ZSTD Parquet shards (20M rows) + tenants.parquet (50K rows) + CSVs for PostgreSQL COPY
python generate_dataset.py --config config.json --out-dir ./data --export-csv
```

### 2. Run Local Self-Hosted Engines (DuckDB 2.0.1, ClickHouse 26.11, PostgreSQL 19.0)

```bash
# Automatically runs DuckDB (Parquet & Native), then spins up ClickHouse 26.11 and PostgreSQL 19.0
# one container at a time with an isolated 4 vCPU / 6 GB RAM quota
python run_local_benchmark.py --config config.json --data-dir ./data --out ./results/local_results.json
```

### 3. (Optional) Run Live Amazon Athena Benchmark (Trino v3 vs. DuckDB Engine)

Requires AWS credentials configured for one of the Athena DuckDB preview regions (`us-east-1`, `us-east-2`, `us-west-2`, `eu-west-1`, or `ap-northeast-1`). All temporary S3 objects, Glue tables, and Athena workgroups are automatically deleted in `finally:` upon completion.

```bash
python run_athena_benchmark.py --config config.json --data-dir ./data --out ./results/athena_results.json
```
