"""DAG 3 logic: PostgreSQL silver -> gold.

All aggregation happens in SQL (sql/gold/transforms). Python only orchestrates,
wraps each step in a transaction, logs results and records lineage/DQ.
"""
from __future__ import annotations

from src.database import audit_repository as audit
from src.database.postgres_client import PostgresClient, run_sql_file
from src.utils.config import Settings
from src.utils.logger import get_logger
from src.utils.run_context import RunContext
from src.validation import data_quality as dq

log = get_logger("gold")

GOLD_TABLES = ["dim_period", "dim_financial_year", "monthly_iip_summary", "annual_iip_summary",
               "sector_performance", "category_analysis", "iip_kpis"]

STEPS = {
    "calculate_monthly_metrics": (["010_dimensions.sql", "020_monthly_metrics.sql"],
                                  ["dim_period", "dim_financial_year", "monthly_iip_summary"]),
    "calculate_annual_metrics": (["030_annual_metrics.sql"], ["annual_iip_summary"]),
    "calculate_sector_performance": (["040_sector_performance.sql"], ["sector_performance"]),
    "calculate_category_analysis": (["050_category_analysis.sql"], ["category_analysis"]),
    "calculate_growth_rates": (["060_growth_rates.sql", "070_kpis.sql"], ["iip_kpis"]),
}

GOLD_SOURCES = {
    "dim_period": "silver.iip_monthly",
    "dim_financial_year": "silver.iip_monthly, silver.iip_annual",
    "monthly_iip_summary": "silver.iip_monthly (GENERAL)",
    "annual_iip_summary": "silver.iip_annual (GENERAL, CATEGORY)",
    "sector_performance": "silver.iip_monthly (Sectoral, CATEGORY)",
    "category_analysis": "silver.iip_monthly (non-General)",
    "iip_kpis": "gold_stage monthly/sector/category/annual tables",
}

YOY_TOLERANCE_PCT = 0.2   # published growth is computed from unrounded indices


def _params(settings: Settings, ctx: RunContext) -> dict:
    return {"source_system": settings.source_system,
            "transformation_version": settings.transformation_version,
            "gold_run_id": ctx.pipeline_run_id}


def _count(db: PostgresClient, table: str) -> int:
    return int(db.fetch_value(f"SELECT COUNT(*) FROM {table}"))


def validate_silver_data(settings: Settings, db: PostgresClient, ctx: RunContext) -> dict:
    counts = db.fetch_one("""
        SELECT (SELECT COUNT(*) FROM silver.iip_monthly WHERE source_system = %(s)s) AS monthly,
               (SELECT COUNT(*) FROM silver.iip_annual  WHERE source_system = %(s)s) AS annual,
               (SELECT COUNT(*) FROM silver.iip_monthly
                 WHERE source_system = %(s)s AND hierarchy_level = 'GENERAL') AS monthly_general
    """, {"s": settings.source_system})
    results = [
        dq.DQResult("silver_monthly_not_empty", "silver.iip_monthly", counts["monthly"], counts["monthly"],
                    0 if counts["monthly"] else 1, dq.PASS if counts["monthly"] else dq.FAIL),
        dq.DQResult("silver_annual_not_empty", "silver.iip_annual", counts["annual"], counts["annual"],
                    0 if counts["annual"] else 1, dq.PASS if counts["annual"] else dq.WARN),
        dq.DQResult("silver_general_index_present", "silver.iip_monthly", counts["monthly"],
                    counts["monthly_general"], 0 if counts["monthly_general"] else 1,
                    dq.PASS if counts["monthly_general"] else dq.FAIL),
    ]
    audit.insert_dq_results(db, ctx, [r.as_dict() for r in results])
    failed = [r.check_name for r in results if r.status == dq.FAIL]
    if failed:
        raise ValueError(f"Silver layer not ready for gold ({settings.source_system}): {failed}")
    log.info("Silver ready: %s", counts)
    return counts


def run_step(step: str, settings: Settings, db: PostgresClient, ctx: RunContext) -> dict:
    files, tables = STEPS[step]
    with db.transaction() as conn:
        for name in files:
            log.info("Running sql/gold/transforms/%s", name)
            run_sql_file(conn, f"gold/transforms/{name}", _params(settings, ctx))
    counts = {f"gold_stage.{t}": _count(db, f"gold_stage.{t}") for t in tables}
    log.info("%s -> %s", step, counts)
    return counts


def load_gold_tables(settings: Settings, db: PostgresClient, ctx: RunContext) -> dict:
    with db.transaction() as conn:
        run_sql_file(conn, "gold/transforms/080_load_gold.sql")
        with conn.cursor() as cur:
            counts = {}
            for t in GOLD_TABLES:
                cur.execute(f"SELECT COUNT(*) FROM gold.{t}")
                counts[f"gold.{t}"] = cur.fetchone()[0]
        for t in GOLD_TABLES:
            audit.record_lineage(db, ctx, source_layer="silver", source_objects=GOLD_SOURCES[t],
                                 target_layer="gold", target_objects=f"gold.{t}", records_in=None,
                                 records_out=counts[f"gold.{t}"],
                                 transformation_version=settings.transformation_version,
                                 status="SUCCESS", details={"refresh": "full, transactional"}, conn=conn)
    log.info("Gold tables published: %s", counts)
    return counts


def validate_gold_tables(settings: Settings, db: PostgresClient, ctx: RunContext) -> dict:
    results: list[dq.DQResult] = []

    for t in GOLD_TABLES:
        g, s = _count(db, f"gold.{t}"), _count(db, f"gold_stage.{t}")
        results.append(dq.DQResult("gold_matches_stage_row_count", f"gold.{t}", s, min(g, s), abs(g - s),
                                   dq.PASS if g == s else dq.FAIL))

    silver_general = int(db.fetch_value(
        "SELECT COUNT(*) FROM silver.iip_monthly WHERE hierarchy_level = 'GENERAL' AND source_system = %s",
        (settings.source_system,)))
    gold_monthly = _count(db, "gold.monthly_iip_summary")
    results.append(dq.DQResult("gold_monthly_complete_vs_silver", "gold.monthly_iip_summary", silver_general,
                               min(gold_monthly, silver_general), abs(silver_general - gold_monthly),
                               dq.PASS if gold_monthly == silver_general else dq.FAIL))

    impossible = int(db.fetch_value("""
        SELECT (SELECT COUNT(*) FROM gold.monthly_iip_summary WHERE mom_growth_pct <= -100 OR yoy_growth_pct <= -100)
             + (SELECT COUNT(*) FROM gold.sector_performance WHERE mom_growth_pct <= -100 OR yoy_growth_pct <= -100)
             + (SELECT COUNT(*) FROM gold.annual_iip_summary WHERE annual_growth_pct <= -100)"""))
    results.append(dq.DQResult("gold_growth_rates_possible", "gold.*", gold_monthly, gold_monthly - impossible,
                               impossible, dq.PASS if impossible == 0 else dq.FAIL,
                               {"rule": "an index > 0 cannot fall by 100 percent or more"}))

    cmp = db.fetch_one("""
        SELECT COUNT(*) AS compared,
               COUNT(*) FILTER (WHERE ABS(yoy_vs_source_diff_pct) > %s) AS mismatched,
               MAX(ABS(yoy_vs_source_diff_pct)) AS max_abs_diff
        FROM gold.monthly_iip_summary WHERE yoy_vs_source_diff_pct IS NOT NULL""", (YOY_TOLERANCE_PCT,))
    examples = db.fetch_all("""
        SELECT base_year, period_date, yoy_growth_pct, source_growth_rate_pct
        FROM gold.monthly_iip_summary WHERE ABS(yoy_vs_source_diff_pct) > %s
        ORDER BY ABS(yoy_vs_source_diff_pct) DESC LIMIT 10""", (YOY_TOLERANCE_PCT,))
    results.append(dq.DQResult(
        "computed_yoy_matches_published_growth", "gold.monthly_iip_summary", cmp["compared"],
        cmp["compared"] - cmp["mismatched"], cmp["mismatched"],
        dq.PASS if cmp["mismatched"] == 0 else dq.WARN,
        {"tolerance_pct_points": YOY_TOLERANCE_PCT, "max_abs_diff": cmp["max_abs_diff"],
         "largest_differences": examples}))

    kpis = {r["kpi_name"] for r in db.fetch_all("SELECT kpi_name FROM gold.iip_kpis")}
    required = {"latest_iip_index", "latest_mom_growth_pct", "latest_yoy_growth_pct"}
    missing = sorted(required - kpis)
    results.append(dq.DQResult("required_kpis_present", "gold.iip_kpis", len(required),
                               len(required) - len(missing), len(missing),
                               dq.PASS if not missing else dq.FAIL, {"missing": missing}))

    audit.insert_dq_results(db, ctx, [r.as_dict() for r in results])
    summary = {s: sum(r.status == s for r in results) for s in (dq.PASS, dq.WARN, dq.FAIL)}
    for r in results:
        if r.status != dq.PASS:
            log.warning("Gold DQ %s on %s: %s (%s failed of %s)", r.check_name, r.table_name, r.status,
                        r.records_failed, r.records_checked)
    failed = [r.check_name for r in results if r.status == dq.FAIL]
    if failed:
        raise ValueError(f"Gold validation FAILED: {failed}. See silver.data_quality_results.")
    log.info("Gold validation: %s", summary)
    return summary
