# Databricks notebook source
# MAGIC %md
# MAGIC # ▶ Run the whole pipeline (same order as the job)
# MAGIC actions → bronze → silver → gold → quality → anomaly → AI. One shared `run_id` for the whole run.
# MAGIC Use this when the job/bundle is not deployed.

# COMMAND ----------

from datetime import datetime, timezone

run_id = f"run-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}"
steps = ["09_actions", "02_bronze_ingest", "03_silver_transform", "04_gold_publish",
         "05_quality_reconcile", "06_anomaly_scoring", "07_ai_incident"]
for nb in steps:
    params = {"run_id": run_id}
    if nb == "09_actions":
        params["mode"] = "execute_approved"
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {nb} ...", end=" ")
    out = dbutils.notebook.run(f"./{nb}", 1200, params)
    print(out or "ok")
print("run_id =", run_id)

# COMMAND ----------

display(spark.sql(f"SELECT step, status, rows_in, rows_out, error_class, details FROM madhusudhan_m.ops.run_log "
                  f"WHERE run_id = '{run_id}' ORDER BY started_at"))
display(spark.sql("SELECT exception_type, file_name, severity, status, risk_score, affected_records, "
                  "revenue_at_risk, proposed_action, ai_summary FROM madhusudhan_m.ops.exceptions "
                  "ORDER BY updated_at DESC"))
