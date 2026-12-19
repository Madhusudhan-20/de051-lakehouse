# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Controlled actions (approval + dry run + execution)
# MAGIC Runs as the **first task of the job**: executes actions a human has APPROVED (in the app or below).
# MAGIC * Only allow-listed action types; parameters are validated against the manifest/config.
# MAGIC * Every action has a **dry run** that shows exactly what would change, stored with the approval.
# MAGIC * Nothing is ever deleted: actions change manifest flags / mappings and let the idempotent pipeline re-run.
# MAGIC
# MAGIC Notebook use without the app: pick an `exception_id`, set `approver`, choose `mode`:
# MAGIC `dry_run` (preview only) → `approve` (records approval) → run the job (or `execute_approved`).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import json
import uuid

ALLOWED = cfg["allowed_actions"]
EXC, ACT, MAN = f"{CAT}.ops.exceptions", f"{CAT}.ops.actions", f"{CAT}.ops.file_manifest"
dbutils.widgets.text("exception_id", "")
dbutils.widgets.text("approver", "")
dbutils.widgets.dropdown("mode", "execute_approved", ["execute_approved", "dry_run", "approve"])
MODE = dbutils.widgets.get("mode")


def validate(action_type: str, params: dict):
    assert action_type in ALLOWED, f"action {action_type} not allow-listed"
    if action_type == "APPLY_SCHEMA_MAPPING":
        src = cfg["sources"][params["source"]]
        assert params["to_column"] in src["columns"], "to_column not in contract"
        m = spark.table(MAN).where(F.col("file_name") == params["file_name"]).first()
        assert m and params["from_column"] in m.extra_columns, "from_column not an extra column of that file"
        assert params["to_column"] in m.missing_columns, "to_column is not missing in that file"
    if action_type in ("REPROCESS_FILE", "ACK_DUPLICATE_BATCH"):
        assert spark.table(MAN).where(F.col("file_name") == params.get("file_name")).count() == 1, "unknown file"


def dry_run(action_type: str, params: dict) -> dict:
    validate(action_type, params)
    if action_type == "APPLY_SCHEMA_MAPPING":
        rules = [r["id"] for r in cfg["sources"][params["source"]]["rules"] if r["column"] == params["to_column"]]
        ttype = cfg["sources"][params["source"]]["columns"][params["to_column"]]
        q = spark.table(f"{CAT}.silver.{params['source']}_quarantine").where(F.col("_file_name") == params["file_name"])
        rec = q.where(F.expr(f"size(array_except(dq_errors, array({','.join(repr(x) for x in rules)}))) = 0")) \
               .where(F.expr(f"try_cast(get_json_object(_rescued_data, '$.{params['from_column']}') AS {ttype}) IS NOT NULL"))
        n_q, n_rec = q.count(), rec.count()
        rev = 0.0
        if params["source"] == "orders":
            rev = rec.selectExpr(f"sum(try_cast(get_json_object(_rescued_data, '$.{params['from_column']}') AS INT)"
                                 f" * try_cast(_raw_unit_price AS DOUBLE)) v").first().v or 0.0
        return {"changes": [f"add mapping {params['from_column']} -> {params['to_column']} for {params['source']}",
                            f"re-queue {params['file_name']} for Silver (bronze evidence unchanged)"],
                "quarantined_now": n_q, "rows_recovered": n_rec, "rows_still_quarantined": n_q - n_rec,
                "revenue_restored_to_gold": round(float(rev), 2), "deletes": 0}
    if action_type == "REPROCESS_FILE":
        n = spark.table(MAN).where(F.col("file_name") == params["file_name"]).first().row_count
        return {"changes": [f"re-queue {params['file_name']} for Silver; MERGE is idempotent"], "bronze_rows": n,
                "deletes": 0}
    if action_type == "ACK_DUPLICATE_BATCH":
        return {"changes": [f"mark {params['file_name']} DUPLICATE_ACKNOWLEDGED (stays out of Silver)"], "deletes": 0}
    return {"changes": ["no data change - status update only"], "deletes": 0}


def execute(action_type: str, params: dict, exception_id: str) -> dict:
    validate(action_type, params)
    new_status = "ACKNOWLEDGED"
    if action_type == "APPLY_SCHEMA_MAPPING":
        spark.sql(f"""MERGE INTO {CAT}.ops.schema_mappings t
            USING (SELECT '{params['source']}' source, '{params['from_column']}' from_column,
                          '{params['to_column']}' to_column) s
            ON t.source = s.source AND t.to_column = s.to_column
            WHEN MATCHED THEN UPDATE SET from_column = s.from_column, active = true, action_id = '{params['_action_id']}',
                 approved_by = '{params['_approver']}', approved_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (source, from_column, to_column, active, action_id, approved_by, approved_at)
                 VALUES (s.source, s.from_column, s.to_column, true, '{params['_action_id']}', '{params['_approver']}',
                         current_timestamp())""")
        spark.sql(f"UPDATE {MAN} SET silver_status = 'PENDING' WHERE file_name = '{params['file_name']}'")
        new_status = "REMEDIATION_APPLIED"
    elif action_type == "REPROCESS_FILE":
        spark.sql(f"UPDATE {MAN} SET silver_status = 'PENDING' WHERE file_name = '{params['file_name']}'")
        new_status = "REMEDIATION_APPLIED"
    elif action_type == "ACK_DUPLICATE_BATCH":
        spark.sql(f"UPDATE {MAN} SET status = 'DUPLICATE_ACKNOWLEDGED' WHERE file_name = '{params['file_name']}'")
    elif action_type == "WAIT_AND_RERUN":
        new_status = "WAITING"
    spark.sql(f"UPDATE {EXC} SET status = '{new_status}', updated_at = current_timestamp() "
              f"WHERE exception_id = '{exception_id}'")
    return {"exception_status": new_status}

# COMMAND ----------

if MODE in ("dry_run", "approve"):
    eid, approver = dbutils.widgets.get("exception_id").strip(), dbutils.widgets.get("approver").strip()
    e = spark.table(EXC).where(F.col("exception_id") == eid).first()
    assert e is not None, "set a valid exception_id widget"
    params = json.loads(e.action_params or "{}")
    preview = dry_run(e.proposed_action, params)
    print(json.dumps({"exception": e.exception_type, "file": e.file_name, "action": e.proposed_action,
                      "params": params, "dry_run": preview}, indent=2))
    if MODE == "approve":
        assert approver, "approver is required for approval"
        pending = spark.table(ACT).where((F.col("exception_id") == eid) & (F.col("status") == "APPROVED")).count()
        if e.status != "OPEN" or pending:
            print(f"Not approved again: exception status is {e.status}, {pending} approved action(s) already pending.")
            dbutils.notebook.exit("ALREADY_APPROVED")
        spark.createDataFrame([(str(uuid.uuid4()), eid, e.proposed_action, json.dumps(params), "execute",
                                json.dumps(preview), "APPROVED", approver, now_utc(), approver, now_utc())],
                              "action_id string, exception_id string, action_type string, params string, mode string, "
                              "dry_run_result string, status string, requested_by string, requested_at timestamp, "
                              "approved_by string, approved_at timestamp") \
             .write.mode("append").saveAsTable(ACT)
        spark.sql(f"UPDATE {EXC} SET status='ACTION_APPROVED', updated_at=current_timestamp() WHERE exception_id='{eid}'")
        print("Approved. It will execute at the start of the next pipeline run (or run this notebook with mode=execute_approved).")
    dbutils.notebook.exit(MODE)

# COMMAND ----------

approved = spark.table(ACT).where(F.col("status") == "APPROVED").orderBy("approved_at").collect()
print(f"{len(approved)} approved action(s) to execute")
done_exceptions = set()
for a in approved:
    if a.exception_id in done_exceptions:   # one execution per exception per run
        spark.sql(f"UPDATE {ACT} SET status = 'SKIPPED_DUPLICATE', executed_run = '{RUN_ID}', "
                  f"executed_at = current_timestamp() WHERE action_id = '{a.action_id}'")
        continue
    done_exceptions.add(a.exception_id)
    with logger.step(f"action:{a.action_type}:{a.action_id[:8]}", raise_on_error=False) as s:
        params = json.loads(a.params or "{}")
        params.update(_action_id=a.action_id, _approver=(a.approved_by or "").replace("'", ""))
        try:
            res = execute(a.action_type, params, a.exception_id)
            status = "EXECUTED"
        except Exception as ex:  # noqa: BLE001
            res, status = {"error": str(ex)[:500]}, "FAILED"
        spark.sql(f"UPDATE {ACT} SET status = '{status}', executed_run = '{RUN_ID}', executed_at = current_timestamp(), "
                  f"execution_result = '{json.dumps(res).replace(chr(39), '')}' WHERE action_id = '{a.action_id}'")
        s["details"] = {"action_id": a.action_id, "exception_id": a.exception_id, "result": res}
        if status == "FAILED":
            s["status"] = "WARNING"
display(spark.table(ACT).orderBy(F.desc("requested_at")))
