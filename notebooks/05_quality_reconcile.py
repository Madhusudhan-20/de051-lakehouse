# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Quality, reconciliation and exceptions
# MAGIC Checks: **schema** (from Bronze), **completeness** and **validity** (from Silver), plus here **uniqueness**,
# MAGIC **freshness** and **Silver↔Gold reconciliation**. Failures become rows in `ops.exceptions` with the affected
# MAGIC file/records, revenue at risk, the evidence and a proposed (allow-listed) action. Exception ids are deterministic,
# MAGIC so re-runs update rather than duplicate them.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import hashlib
import json

THRESH = cfg["quarantine_threshold_pct"]
MAN = spark.table(f"{CAT}.ops.file_manifest")
checks = []  # (dataset, file, check_type, rule_id, severity, status, failed, total, details)


def exc_id(*parts):
    return hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:16]


def latest_stats():
    w = Window.partitionBy("file_name").orderBy(F.col("processed_at").desc())
    return (spark.table(f"{CAT}.ops.silver_file_stats").withColumn("rn", F.row_number().over(w))
            .where("rn = 1").drop("rn"))

# COMMAND ----------

# ---- uniqueness ---------------------------------------------------------------------------------
for name, src in cfg["sources"].items():
    t = table(cfg, src["silver_table"])
    if not spark.catalog.tableExists(t):
        continue
    df = spark.table(t)
    total, dup = df.count(), df.groupBy(*src["keys"]).count().where("count > 1").count()
    checks.append((name, None, "uniqueness", f"{name}_key_unique", "error", "PASS" if dup == 0 else "FAIL", dup, total,
                   f"keys={src['keys']}"))

# ---- reconciliation Silver vs Gold ---------------------------------------------------------------
recon = {}
if spark.catalog.tableExists(f"{CAT}.gold.daily_sales"):
    s = spark.table(f"{CAT}.silver.orders").agg(F.count(F.lit(1)).alias("n"), F.sum("net_amount").alias("v")).first()
    g = spark.table(f"{CAT}.gold.daily_sales").agg(F.sum("order_lines").alias("n"), F.sum("net_revenue").alias("v")).first()
    ok = (s.n == g.n) and (float(s.v or 0) == float(g.v or 0))
    recon = {"silver_lines": s.n, "gold_lines": g.n, "silver_revenue": float(s.v or 0), "gold_revenue": float(g.v or 0)}
    checks.append(("gold.daily_sales", None, "reconciliation", "silver_eq_gold", "error", "PASS" if ok else "FAIL",
                   abs((s.n or 0) - (g.n or 0)), s.n, json.dumps(recon)))

# ---- freshness: each feed must have delivered the latest business date --------------------------
fresh_src = [n for n, s in cfg["sources"].items() if s["freshness_check"]]
latest = {r.source: r.d for r in MAN.where(F.col("status") == "INGESTED").groupBy("source")
          .agg(F.max("business_date").alias("d")).collect()}
expected_date = max([latest[s] for s in fresh_src if s in latest], default=None)
stale = {}
for sname in fresh_src:
    d = latest.get(sname)
    lag = (expected_date - d).days if (expected_date and d) else None
    ok = lag == 0
    if not ok:
        stale[sname] = (d, lag)
    checks.append((sname, None, "freshness", f"{sname}_delivered_latest_day", "error", "PASS" if ok else "FAIL",
                   lag or 0, 1, f"latest={d} expected={expected_date}"))

(spark.createDataFrame(checks, "dataset string, file_name string, check_type string, rule_id string, severity string, "
                               "status string, failed_count bigint, total_count bigint, details string")
 .withColumn("run_id", F.lit(RUN_ID)).withColumn("checked_at", F.current_timestamp())
 .select(*[c.name for c in spark.table(f"{CAT}.ops.dq_results").schema])
 .write.mode("append").saveAsTable(f"{CAT}.ops.dq_results"))
display(spark.createDataFrame(checks, "dataset string, file_name string, check_type string, rule_id string, "
                                      "severity string, status string, failed bigint, total bigint, details string"))

# COMMAND ----------

# ---- build exceptions --------------------------------------------------------------------------
stats = {r.file_name: r for r in latest_stats().collect()}
mappings = {(r.source, r.to_column) for r in spark.table(f"{CAT}.ops.schema_mappings").where("active").collect()}
exceptions = []


def quarantine_evidence(src_name, file_name, qty_expr="try_cast(_raw_quantity AS INT)"):
    qt = f"{CAT}.silver.{src_name}_quarantine"
    if not spark.catalog.tableExists(qt):
        return {}, 0.0
    q = spark.table(qt).where(F.col("_file_name") == file_name)
    rules = [r.asDict() for r in q.select(F.explode("dq_errors").alias("rule_id")).groupBy("rule_id").count()
             .orderBy(F.desc("count")).limit(5).collect()]
    sample = [r.asDict() for r in q.limit(3).collect()]
    rev = 0.0
    if src_name == "orders":
        rev = q.selectExpr(f"sum(coalesce({qty_expr},0) * coalesce(try_cast(_raw_unit_price AS DOUBLE),0)) v").first().v or 0.0
    for r in sample:
        r.pop("_quarantined_at", None)
    return {"failed_rules": rules, "sample_records": sample}, float(rev)


for m in MAN.where("schema_drift").collect():
    st = stats.get(m.file_name)
    src_cfg = cfg["sources"][m.source]
    proposal, params = "MANUAL_REVIEW", {}
    qty_expr = "try_cast(_raw_quantity AS INT)"
    if len(m.missing_columns) == 1 and m.extra_columns:
        target = m.missing_columns[0]
        ttype = src_cfg["columns"][target]
        q = spark.table(f"{CAT}.bronze.{m.source}_raw").where(F.col("_file_hash") == m.file_hash)
        best = None
        for c in m.extra_columns:   # pick the extra column whose values cast cleanly to the missing column's type
            ok = q.selectExpr(f"avg(CASE WHEN try_cast(get_json_object(_rescued_data, '$.{c}') AS {ttype}) "
                              f"IS NOT NULL THEN 1 ELSE 0 END) r").first().r or 0
            if best is None or ok > best[1]:
                best = (c, ok)
        if best and best[1] >= 0.95:
            proposal = "APPLY_SCHEMA_MAPPING"
            params = {"source": m.source, "from_column": best[0], "to_column": target, "file_name": m.file_name,
                      "castable_ratio": round(best[1], 3)}
            if target == "quantity":
                qty_expr = f"try_cast(get_json_object(_rescued_data, '$.{best[0]}') AS INT)"
    ev, rev = quarantine_evidence(m.source, m.file_name, qty_expr)
    resolved = all((m.source, c) in mappings for c in m.missing_columns) and st is not None \
        and st.bronze_rows and (100.0 * st.quarantined / st.bronze_rows) < THRESH
    exceptions.append(dict(
        exception_type="SCHEMA_DRIFT", classification="SOURCE_DATA", dataset=m.source, file_name=m.file_name,
        affected_records=int(st.quarantined if st else m.row_count or 0), revenue_at_risk=round(rev, 2),
        detail=f"missing={list(m.missing_columns)} extra={list(m.extra_columns)}",
        evidence={"manifest": {"file": m.file_name, "hash": m.file_hash[:12], "rows": m.row_count,
                               "missing_columns": list(m.missing_columns), "extra_columns": list(m.extra_columns)},
                  "silver_stats": st.asDict() if st else None, **ev, "proposed_mapping": params},
        proposed_action=proposal, action_params=params, status="RESOLVED" if resolved else None))

for m in MAN.where(F.col("status").isin("DUPLICATE_BATCH", "DUPLICATE_ACKNOWLEDGED")).collect():
    orig = MAN.where(F.col("file_name") == m.duplicate_of).first()
    exceptions.append(dict(
        exception_type="DUPLICATE_BATCH", classification="SOURCE_DATA", dataset=m.source, file_name=m.file_name,
        affected_records=int(orig.row_count or 0) if orig else 0, revenue_at_risk=0.0,
        detail=f"byte-identical (sha256 {m.file_hash[:12]}) to already ingested {m.duplicate_of}; blocked before Silver",
        evidence={"file": m.file_name, "duplicate_of": m.duplicate_of, "sha256": m.file_hash,
                  "rows_prevented_from_double_count": orig.row_count if orig else None,
                  "revenue_double_count_prevented": stats[m.duplicate_of].revenue if m.duplicate_of in stats else None},
        proposed_action="ACK_DUPLICATE_BATCH", action_params={"file_name": m.file_name},
        status="ACKNOWLEDGED" if m.status == "DUPLICATE_ACKNOWLEDGED" else None))

for sname in fresh_src:
    if sname in stale and expected_date:
        d, lag = stale[sname]
        missing_day = expected_date
        o = spark.table(f"{CAT}.silver.orders").where(F.col("_business_date") == F.lit(missing_day))
        agg = o.agg(F.countDistinct("order_id").alias("n"), F.sum("net_amount").alias("v")).first()
        exceptions.append(dict(
            exception_type="DELAYED_FILE", classification="DEPENDENCY", dataset=sname,
            file_name=f"{sname}_{missing_day:%Y%m%d}.*",
            affected_records=int(agg.n or 0), revenue_at_risk=float(agg.v or 0),
            detail=f"{sname} latest business date {d}, expected {expected_date} (lag {lag} day)",
            evidence={"latest_delivered": str(d), "expected": str(expected_date), "lag_days": lag,
                      "orders_without_logistics_status": agg.n, "order_value_without_status": float(agg.v or 0)},
            proposed_action="WAIT_AND_RERUN", action_params={"source": sname, "business_date": str(missing_day)},
            status=None))
    else:   # resolve an earlier delayed-file exception once the feed is fresh
        exceptions.append(dict(exception_type="DELAYED_FILE", dataset=sname, _resolve_only=True))

for fname, st in stats.items():
    if st.bronze_rows and 100.0 * st.quarantined / st.bronze_rows >= THRESH \
            and not MAN.where((F.col("file_name") == fname) & F.col("schema_drift")).count():
        ev, rev = quarantine_evidence(st.source, fname)
        exceptions.append(dict(
            exception_type="DQ_BREACH", classification="SOURCE_DATA", dataset=st.source, file_name=fname,
            affected_records=int(st.quarantined), revenue_at_risk=round(rev, 2),
            detail=f"{st.quarantined}/{st.bronze_rows} rows quarantined (threshold {THRESH}%)",
            evidence={"silver_stats": st.asDict(), **ev}, proposed_action="MANUAL_REVIEW", action_params={},
            status=None))

if recon and any(c[2] == "reconciliation" and c[5] == "FAIL" for c in checks):
    exceptions.append(dict(exception_type="RECONCILIATION_MISMATCH", classification="UNKNOWN", dataset="gold.daily_sales",
                           file_name=None, affected_records=abs(recon["silver_lines"] - recon["gold_lines"]),
                           revenue_at_risk=abs(recon["silver_revenue"] - recon["gold_revenue"]), detail=json.dumps(recon),
                           evidence=recon, proposed_action="REPROCESS_FILE", action_params={}, status=None))
print(f"{len(exceptions)} exception records evaluated")

# COMMAND ----------

# ---- upsert exceptions (deterministic id; keep human/AI fields; status only moves forward) ----------
rows = []
for e in exceptions:
    eid = exc_id(e["exception_type"], e["dataset"], e.get("file_name") if e["exception_type"] != "DELAYED_FILE" else "")
    if e.get("_resolve_only"):
        spark.sql(f"UPDATE {CAT}.ops.exceptions SET status='RESOLVED', updated_at=current_timestamp(), "
                  f"last_seen_run='{RUN_ID}' WHERE exception_id='{eid}' AND status <> 'RESOLVED'")
        continue
    rows.append((eid, e["exception_type"], e["classification"], e["dataset"], e.get("file_name"),
                 int(e["affected_records"]), float(e["revenue_at_risk"]), e["detail"],
                 json.dumps(e["evidence"], default=str), e["proposed_action"], json.dumps(e["action_params"]),
                 e.get("status")))
if rows:
    spark.createDataFrame(rows, """exception_id string, exception_type string, classification string, dataset string,
        file_name string, affected_records bigint, revenue_at_risk double, detail string, evidence string,
        proposed_action string, action_params string, new_status string""").createOrReplaceTempView("exc_src")
    spark.sql(f"""
      MERGE INTO {CAT}.ops.exceptions t USING exc_src s ON t.exception_id = s.exception_id
      WHEN MATCHED THEN UPDATE SET
        t.affected_records = s.affected_records, t.revenue_at_risk = s.revenue_at_risk, t.detail = s.detail,
        t.evidence = s.evidence, t.proposed_action = s.proposed_action,
        t.action_params = CASE WHEN t.status IN ('OPEN') THEN s.action_params ELSE t.action_params END,
        t.status = COALESCE(s.new_status, t.status),
        t.last_seen_run = '{RUN_ID}', t.updated_at = current_timestamp()
      WHEN NOT MATCHED THEN INSERT (exception_id, exception_type, classification, dataset, file_name, severity, status,
        affected_records, revenue_at_risk, detail, evidence, proposed_action, action_params, first_seen_run,
        last_seen_run, created_at, updated_at)
      VALUES (s.exception_id, s.exception_type, s.classification, s.dataset, s.file_name, 'MEDIUM',
        COALESCE(s.new_status, 'OPEN'), s.affected_records, s.revenue_at_risk, s.detail, s.evidence, s.proposed_action,
        s.action_params, '{RUN_ID}', '{RUN_ID}', current_timestamp(), current_timestamp())""")

display(spark.sql(f"""SELECT exception_type, dataset, file_name, status, affected_records, revenue_at_risk,
                      proposed_action, detail FROM {CAT}.ops.exceptions ORDER BY updated_at DESC"""))
