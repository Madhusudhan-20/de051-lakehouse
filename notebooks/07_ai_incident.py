# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · AI incident explanation (grounded, guard-railed)
# MAGIC For each OPEN exception the evidence JSON (manifest, reconciliation stats, failing rules, sample synthetic records,
# MAGIC risk score and its top contributing metrics, recent failed steps) is sent to `ai_query` with a strict prompt.
# MAGIC * The model may only pick an action from the allow-list; anything else is replaced by the deterministic proposal.
# MAGIC * The prompt, the model name and guard-rail notes are stored with the answer for audit.
# MAGIC * The AI never executes anything - a human approves actions in the app (or notebook 10).
# MAGIC * If the AI budget is exhausted or the call fails, a template summary built from the same evidence is used.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import json
from lakehouse.ai import build_prompt, parse_response, template_summary

MODEL = cfg["ai"]["model"]
ALLOWED = list(cfg["allowed_actions"].keys())
dbutils.widgets.dropdown("force", "no", ["no", "yes"])
force = dbutils.widgets.get("force") == "yes"

cond = "status = 'OPEN'" + ("" if force else " AND (ai_summary IS NULL OR ai_model = 'template-fallback')")
todo = spark.sql(f"SELECT * FROM {CAT}.ops.exceptions WHERE {cond} ORDER BY risk_score DESC NULLS LAST "
                 f"LIMIT {int(cfg['ai']['max_exceptions_per_run'])}").collect()
print(f"{len(todo)} exception(s) to explain with {MODEL}")
if not todo:
    dbutils.notebook.exit("NOTHING_TO_EXPLAIN")

failed_steps = [r.asDict() for r in spark.sql(
    f"SELECT step, status, error_class, left(error_message, 300) error_message FROM {CAT}.ops.run_log "
    f"WHERE status IN ('FAILED','WARNING') ORDER BY ended_at DESC LIMIT 5").collect()]

prompts = []
for e in todo:
    evidence = {
        "exception": {k: e[k] for k in ["exception_type", "classification", "dataset", "file_name", "affected_records",
                                        "revenue_at_risk", "detail", "proposed_action", "risk_score", "severity"]},
        "action_params": json.loads(e.action_params or "{}"),
        "risk_contributors": json.loads(e.risk_contributors or "[]"),
        "evidence": json.loads(e.evidence or "{}"),
        "recent_step_warnings_or_failures": failed_steps,
        "currency": "INR",
    }
    prompts.append((e.exception_id, build_prompt(evidence, ALLOWED)))

spark.createDataFrame(prompts, "exception_id string, prompt string").createOrReplaceTempView("ai_prompts")

# COMMAND ----------

results = {}
model_used = MODEL
try:
    for r in spark.sql(f"SELECT exception_id, ai_query('{MODEL}', prompt) AS response FROM ai_prompts").collect():
        results[r.exception_id] = r.response
except Exception as ex:  # noqa: BLE001  budget exhausted / endpoint unavailable -> deterministic fallback
    emit("ai_query_failed", error=str(ex)[:300], error_class=classify_error(ex))
    model_used = "template-fallback"

rows = []
for e, (eid, prompt) in zip(todo, prompts):
    if eid in results:
        parsed = parse_response(results[eid], ALLOWED, e.proposed_action or "MANUAL_REVIEW")
        used = MODEL
    else:
        parsed = template_summary(e.asDict())
        used = "template-fallback"
    rows.append((eid, parsed["summary"], parsed["likely_cause"], parsed["classification"], parsed["recommended_action"],
                 parsed["confidence"], used, json.dumps(parsed["guardrail_notes"] + [f"evidence_used={parsed['evidence_used']}"]),
                 prompt))

spark.createDataFrame(rows, """exception_id string, ai_summary string, ai_cause string, ai_classification string,
    ai_action string, ai_confidence string, ai_model string, ai_guardrail_notes string, ai_prompt string"""
                      ).createOrReplaceTempView("ai_out")
spark.sql(f"""MERGE INTO {CAT}.ops.exceptions t USING ai_out s ON t.exception_id = s.exception_id
  WHEN MATCHED THEN UPDATE SET t.ai_summary = s.ai_summary, t.ai_cause = s.ai_cause,
    t.ai_classification = s.ai_classification, t.ai_action = s.ai_action, t.ai_confidence = s.ai_confidence,
    t.ai_model = s.ai_model, t.ai_guardrail_notes = s.ai_guardrail_notes, t.ai_prompt = s.ai_prompt,
    t.updated_at = current_timestamp()""")

with logger.step("ai:incident_summaries") as s:
    s["rows_out"] = len(rows)
    s["details"] = {"model": model_used, "exceptions": [r[0] for r in rows]}

display(spark.sql(f"""SELECT exception_type, file_name, severity, risk_score, classification AS rule_classification,
    ai_classification, proposed_action, ai_action, ai_summary, ai_cause, ai_confidence, ai_model, ai_guardrail_notes
    FROM {CAT}.ops.exceptions WHERE ai_summary IS NOT NULL ORDER BY updated_at DESC"""))
