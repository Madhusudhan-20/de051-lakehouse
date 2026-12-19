# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates schemas, the landing volume and the operational (audit) tables in catalog `madhusudhan_m`.
# MAGIC Safe to re-run (all `IF NOT EXISTS`). Set `reset=yes` to drop everything and start clean.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

dbutils.widgets.dropdown("reset", "no", ["no", "yes"])
if dbutils.widgets.get("reset") == "yes":
    for s in ["bronze", "silver", "gold", "ops"]:
        spark.sql(f"DROP SCHEMA IF EXISTS {CAT}.{s} CASCADE")
    print("dropped all schemas")

for s in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.bronze.landing")
for src in cfg["sources"].values():
    dbutils.fs.mkdirs(f"{LANDING}/{src['folder']}")

# COMMAND ----------

ddl = {
    "ops.run_log": RunLogger.SCHEMA,
    "ops.file_manifest": """file_path string, source string, file_name string, file_hash string,
        business_date date, file_size bigint, row_count bigint, status string, schema_drift boolean,
        missing_columns array<string>, extra_columns array<string>, duplicate_of string,
        bronze_run_id string, silver_status string, silver_run_id string, ingested_at timestamp""",
    "ops.silver_file_stats": """run_id string, source string, file_name string, bronze_rows bigint,
        valid_rows bigint, quarantined bigint, exact_duplicates bigint, superseded bigint, kept_rows bigint,
        late_rows bigint, revenue double, processed_at timestamp""",
    "ops.dq_results": """run_id string, checked_at timestamp, dataset string, file_name string,
        check_type string, rule_id string, severity string, status string, failed_count bigint,
        total_count bigint, details string""",
    "ops.exceptions": """exception_id string, exception_type string, classification string, dataset string,
        file_name string, severity string, status string, affected_records bigint, revenue_at_risk double,
        detail string, evidence string, proposed_action string, action_params string,
        risk_score double, risk_contributors string, ai_summary string, ai_cause string,
        ai_classification string, ai_action string, ai_confidence string, ai_model string,
        ai_guardrail_notes string, ai_prompt string, first_seen_run string, last_seen_run string,
        created_at timestamp, updated_at timestamp""",
    "ops.actions": """action_id string, exception_id string, action_type string, params string,
        mode string, dry_run_result string, status string, requested_by string, requested_at timestamp,
        approved_by string, approved_at timestamp, executed_run string, executed_at timestamp,
        execution_result string""",
    "ops.schema_mappings": """source string, from_column string, to_column string, active boolean,
        action_id string, approved_by string, approved_at timestamp""",
    "ops.batch_metrics": """run_id string, source string, file_name string, business_date date,
        row_count double, dup_rate double, invalid_rate double, late_rate double, drift_cols double,
        revenue double, iso_risk double, z_risk double, risk_score double, severity string,
        top_contributors string, scored_at timestamp""",
    "ops.batch_history": """source string, day int, row_count double, dup_rate double, invalid_rate double,
        late_rate double, drift_cols double, revenue double, label int, kind string""",
    "ops.model_eval": """evaluated_at timestamp, source string, metrics string""",
    "ops.test_results": """run_id string, test_name string, status string, detail string, tested_at timestamp""",
}
for t, cols in ddl.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.{t} ({cols}) USING DELTA")
print("tables ready:", ", ".join(ddl))

# COMMAND ----------

# Synthetic labelled batch history for the anomaly model (stands in for past pipeline runs).
from lakehouse.anomaly import generate_history
from lakehouse.datagen import baseline_profile
import pandas as pd

if spark.table(f"{CAT}.ops.batch_history").count() == 0:
    prof = baseline_profile()  # measured size/revenue of a normal synthetic batch
    print("calibration profile:", prof)
    h = pd.concat([generate_history("orders", cfg["anomaly"]["history_days"], profile=prof["orders"]),
                   generate_history("shipments", cfg["anomaly"]["history_days"], profile=prof["shipments"])])
    cols = ["source", "day", "row_count", "dup_rate", "invalid_rate", "late_rate", "drift_cols", "revenue",
            "label", "kind"]
    h = h[cols].astype({"day": int, "label": int, "row_count": float, "drift_cols": float})
    spark.createDataFrame(h).write.mode("append").saveAsTable(f"{CAT}.ops.batch_history")
display(spark.sql(f"SELECT source, kind, count(*) n FROM {CAT}.ops.batch_history GROUP BY ALL ORDER BY 1,2"))
