# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Batch anomaly / risk scoring (data science)
# MAGIC **Inputs per batch (file):** `row_count`, `dup_rate`, `invalid_rate` (quarantined share), `late_rate`,
# MAGIC `drift_cols` (missing + unexpected columns), `revenue`.
# MAGIC **Model:** Isolation Forest per source trained on 60 days of synthetic batch history, plus a robust z-score
# MAGIC (median/MAD) per feature that explains *which* metric drove the score.
# MAGIC `risk = 0.6 · isolation_risk + 0.4 · min(1, max|z| / 6)` → HIGH ≥ 0.7, MEDIUM ≥ 0.4.
# MAGIC **Validation:** time split (train days 0-39, test days 40-59 with injected labelled anomalies) → precision / recall / F1.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import json
import pandas as pd
from lakehouse.anomaly import BatchRiskModel, evaluate, severity, FEATURES

A = cfg["anomaly"]
hist = spark.table(f"{CAT}.ops.batch_history").toPandas()

evals = []
for src, g in hist.groupby("source"):
    m = evaluate(g, A["train_days"], A["contamination"], threshold=0.5)
    evals.append((src, json.dumps(m)))
    print(src, m)
(spark.createDataFrame(evals, "source string, metrics string").withColumn("evaluated_at", F.current_timestamp())
 .select("evaluated_at", "source", "metrics").write.mode("append").saveAsTable(f"{CAT}.ops.model_eval"))

model = BatchRiskModel(A["contamination"]).fit(hist)

# COMMAND ----------

# ---- features for batches handled in THIS run --------------------------------------------------
st = spark.sql(f"""
  SELECT s.source, s.file_name, m.business_date,
         CAST(s.bronze_rows AS DOUBLE) row_count,
         -- only exact re-sent rows count as duplicates; superseded rows are legitimate corrections
         s.exact_duplicates / s.bronze_rows dup_rate,
         s.quarantined / s.bronze_rows invalid_rate,
         COALESCE(s.late_rows / NULLIF(s.valid_rows, 0), 0) late_rate,
         CAST(size(m.missing_columns) + size(m.extra_columns) AS DOUBLE) drift_cols,
         s.revenue
  FROM {CAT}.ops.silver_file_stats s JOIN {CAT}.ops.file_manifest m ON s.file_name = m.file_name
  WHERE s.run_id = '{RUN_ID}' AND s.bronze_rows > 0
  UNION ALL
  -- a re-sent batch: 100% duplicate of an earlier file
  SELECT d.source, d.file_name, d.business_date, CAST(o.row_count AS DOUBLE), 1.0, 0.0, 0.0, 0.0, 0.0
  FROM {CAT}.ops.file_manifest d JOIN {CAT}.ops.file_manifest o ON d.duplicate_of = o.file_name
  WHERE d.status = 'DUPLICATE_BATCH' AND d.bronze_run_id = '{RUN_ID}'
  UNION ALL
  -- an expected batch that never arrived (freshness failure in this run)
  SELECT q.dataset, e.file_name, NULL, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
  FROM {CAT}.ops.dq_results q JOIN {CAT}.ops.exceptions e
    ON e.exception_type = 'DELAYED_FILE' AND e.dataset = q.dataset AND e.status = 'OPEN'
  WHERE q.run_id = '{RUN_ID}' AND q.check_type = 'freshness' AND q.status = 'FAIL'
""").toPandas()

if st.empty:
    print("No batches in this run to score.")
    dbutils.notebook.exit("NOTHING_TO_SCORE")

for f in FEATURES:
    st[f] = st[f].astype(float).fillna(0.0)
scored = model.score(st)
scored["severity"] = [severity(r, A["high_risk"], A["medium_risk"]) for r in scored["risk_score"]]
display(scored[["source", "file_name"] + FEATURES + ["iso_risk", "z_risk", "risk_score", "severity", "top_contributors"]])

import datetime as _dt

cols = ["source", "file_name", "business_date"] + FEATURES + ["iso_risk", "z_risk", "risk_score", "severity",
                                                              "top_contributors"]
recs = []
for r in scored[cols].itertuples(index=False):
    r = list(r)
    r[2] = r[2] if isinstance(r[2], _dt.date) else None
    recs.append(tuple([r[0], r[1], r[2]] + [float(x) for x in r[3:3 + len(FEATURES) + 3]] + [r[-2], r[-1]]))
schema = ("source string, file_name string, business_date date, " + ", ".join(f"{f} double" for f in FEATURES)
          + ", iso_risk double, z_risk double, risk_score double, severity string, top_contributors string")
sdf = (spark.createDataFrame(recs, schema).withColumn("run_id", F.lit(RUN_ID))
       .withColumn("scored_at", F.current_timestamp())
       .select(*[c.name for c in spark.table(f"{CAT}.ops.batch_metrics").schema]))
sdf.write.mode("append").saveAsTable(f"{CAT}.ops.batch_metrics")

# COMMAND ----------

# ---- push scores onto exceptions; raise ANOMALOUS_BATCH where no rule fired --------------------
sdf.createOrReplaceTempView("scores")
spark.sql(f"""
  MERGE INTO {CAT}.ops.exceptions t
  USING (SELECT file_name, source AS dataset, max(risk_score) risk_score, max_by(top_contributors, risk_score) tc,
                max_by(severity, risk_score) sev FROM scores GROUP BY file_name, source) s
  ON t.file_name = s.file_name AND t.dataset = s.dataset AND t.status NOT IN ('RESOLVED')
  WHEN MATCHED THEN UPDATE SET t.risk_score = s.risk_score, t.risk_contributors = s.tc,
       t.severity = CASE WHEN s.sev = 'LOW' THEN 'MEDIUM' ELSE s.sev END, t.updated_at = current_timestamp()
""")
spark.sql(f"""
  MERGE INTO {CAT}.ops.exceptions t
  -- raise only when explainable: HIGH risk AND at least one metric >= 3 robust SDs from history (z_risk >= 0.5)
  USING (SELECT * FROM scores WHERE severity = 'HIGH' AND z_risk >= 0.5) s
  ON t.file_name = s.file_name AND t.dataset = s.source
  WHEN NOT MATCHED THEN INSERT (exception_id, exception_type, classification, dataset, file_name, severity, status,
       affected_records, revenue_at_risk, detail, evidence, proposed_action, action_params, risk_score,
       risk_contributors, first_seen_run, last_seen_run, created_at, updated_at)
  VALUES (substr(sha2(concat('ANOMALOUS_BATCH|', s.source, '|', s.file_name), 256), 1, 16), 'ANOMALOUS_BATCH',
       'UNKNOWN', s.source, s.file_name, 'HIGH', 'OPEN', CAST(s.row_count AS BIGINT), s.revenue,
       'Batch metrics deviate from history although no rule failed', s.top_contributors, 'MANUAL_REVIEW', '{{}}',
       s.risk_score, s.top_contributors, '{RUN_ID}', '{RUN_ID}', current_timestamp(), current_timestamp())
""")
display(spark.sql(f"SELECT exception_type, file_name, severity, risk_score, risk_contributors, status "
                  f"FROM {CAT}.ops.exceptions ORDER BY risk_score DESC NULLS LAST"))
