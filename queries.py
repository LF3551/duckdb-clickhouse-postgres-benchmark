"""
Five production analytical SQL workloads across all benchmarked engines:
  Q1: Full columnar projection & service cost rollup (20M rows, 3/10 cols)
  Q2: Selective 72-hour incident filter (predicate pushdown / sparse index / BRIN)
  Q3: High-cardinality Top-20 tenant spend aggregation (50,000 groups)
  Q4: Star-schema Fact-Dimension JOIN (20M x 50K) + 7-day rolling window
  Q5: Semi-structured JSON payload extraction & uncached LLM cost rollup (20M JSON objects)
"""


def build_queries(engine: str, events_ref: str = "events", tenants_ref: str = "tenants") -> dict[str, str]:
    def r2(expr: str) -> str:
        if engine == "postgres":
            return f"ROUND(CAST(({expr}) AS NUMERIC), 2)"
        return f"ROUND({expr}, 2)"

    q1 = f"""
        SELECT
            service,
            COUNT(*) AS reqs,
            {r2("SUM(cost_usd)")} AS total_cost,
            {r2("AVG(latency_ms)")} AS avg_lat
        FROM {events_ref}
        GROUP BY service
        ORDER BY total_cost DESC, service ASC
    """

    q2 = f"""
        SELECT
            region,
            service,
            COUNT(*) AS err_cnt,
            {r2("AVG(latency_ms)")} AS err_lat
        FROM {events_ref}
        WHERE ts >= TIMESTAMP '2026-11-15 00:00:00'
          AND ts < TIMESTAMP '2026-11-18 00:00:00'
          AND status_code >= 500
        GROUP BY region, service
        ORDER BY err_cnt DESC, region ASC, service ASC
        LIMIT 15
    """

    q3 = f"""
        SELECT
            tenant_id,
            COUNT(*) AS reqs,
            SUM(tokens_used) AS total_tokens,
            {r2("SUM(cost_usd)")} AS spend
        FROM {events_ref}
        GROUP BY tenant_id
        ORDER BY spend DESC, tenant_id ASC
        LIMIT 20
    """

    if engine == "clickhouse":
        day_expr = "toDate(ts)"
        day_str_expr = "toString(day)"
    elif engine == "trino":
        day_expr = "CAST(date_trunc('day', ts) AS DATE)"
        day_str_expr = "CAST(day AS VARCHAR)"
    else:
        day_expr = "CAST(ts AS DATE)"
        day_str_expr = "CAST(day AS VARCHAR)"

    q4 = f"""
        WITH daily AS (
            SELECT
                t.plan,
                {day_expr} AS day,
                SUM(e.cost_usd) AS daily_spend
            FROM {events_ref} e
            JOIN {tenants_ref} t ON e.tenant_id = t.tenant_id
            GROUP BY t.plan, {day_expr}
        )
        SELECT
            plan,
            {day_str_expr} AS day_str,
            {r2("daily_spend")} AS daily_spend,
            {r2("SUM(daily_spend) OVER (PARTITION BY plan ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)")} AS rolling_7d_spend
        FROM daily
        ORDER BY plan ASC, day_str DESC
        LIMIT 20
    """

    if engine == "postgres":
        model_expr = "(payload::jsonb ->> 'model')"
        cache_pred = "(payload::jsonb ->> 'cache_hit') = 'false'"
    elif engine == "clickhouse":
        model_expr = "JSONExtractString(payload, 'model')"
        cache_pred = "JSONExtractBool(payload, 'cache_hit') = false"
    elif engine == "trino":
        model_expr = "json_extract_scalar(payload, '$.model')"
        cache_pred = "json_extract_scalar(payload, '$.cache_hit') = 'false'"
    else:  # duckdb & athena_duckdb
        model_expr = "json_extract_string(payload, '$.model')"
        cache_pred = "json_extract_string(payload, '$.cache_hit') = 'false'"

    q5 = f"""
        SELECT
            {model_expr} AS model,
            COUNT(*) AS uncached_calls,
            {r2("SUM(cost_usd)")} AS uncached_cost
        FROM {events_ref}
        WHERE {cache_pred}
        GROUP BY {model_expr}
        ORDER BY uncached_cost DESC, model ASC
    """

    return {
        "Q1_full_rollup": q1.strip(),
        "Q2_selective_window": q2.strip(),
        "Q3_high_card_topk": q3.strip(),
        "Q4_join_rolling_7d": q4.strip(),
        "Q5_json_telemetry": q5.strip(),
    }
