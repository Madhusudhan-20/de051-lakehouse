# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver (typed, validated, de-duplicated, incremental MERGE)
# MAGIC * Processes only files with `silver_status = PENDING` in the manifest (incremental).
# MAGIC * Approved schema mappings are applied first (e.g. `qty_units -> quantity` once a human approves it).
# MAGIC * Rows breaking an **error** rule go to `silver.<source>_quarantine` with the failed rule ids - never dropped.
# MAGIC * Exact duplicates are removed; for the same business key the latest `updated_ts` wins.
# MAGIC * MERGE only updates when the incoming row is newer **and** different -> re-runs are no-ops (idempotent).
# MAGIC * Every file is reconciled: `bronze_rows = valid + quarantined` and `valid = kept + duplicates + superseded`.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from lakehouse.dq import add_typed_columns, apply_mappings, evaluate_rules, rule_counts, raw

MANIFEST = f"{CAT}.ops.file_manifest"
LATE_DAYS = cfg["late_arrival_days"]
stats_rows, dq_frames, affected = [], [], []

# COMMAND ----------

def process_source(src_name: str, src: dict):
    pending = (spark.table(MANIFEST)
               .where((F.col("source") == src_name) & (F.col("status") == "INGESTED")
                      & (F.col("silver_status") == "PENDING"))
               .select("file_hash", "file_name").collect())
    if not pending:
        print(f"{src_name}: nothing pending")
        return
    hashes = [p.file_hash for p in pending]
    cols, keys, ob = src["columns"], src["keys"], src["order_by"]
    silver_tbl, bronze_tbl = table(cfg, src["silver_table"]), table(cfg, src["bronze_table"])
    quar_tbl = f"{silver_tbl}_quarantine"

    with logger.step(f"silver:{src_name}") as s:
        mappings = [r.asDict() for r in spark.table(f"{CAT}.ops.schema_mappings")
                    .where((F.col("source") == src_name) & F.col("active")).collect()]
        df = spark.table(bronze_tbl).where(F.col("_file_hash").isin(hashes)).withColumnRenamed("_source_file",
                                                                                               "_file_name")
        df = apply_mappings(df, mappings)
        df = add_typed_columns(df, cols)
        df = evaluate_rules(df, src["rules"])

        # ---- quarantine (rows failing an error rule) -----------------------------------------
        quarantine = (df.where(F.size("dq_errors") > 0)
                        .select(*[raw(c) for c in cols], "_rescued_data", "dq_errors", "dq_warnings",
                                "_record_id", "_source_row", "_file_name", "_file_hash", "_business_date")
                        .withColumn("_run_id", F.lit(RUN_ID))
                        .withColumn("_quarantined_at", F.current_timestamp()))
        if spark.catalog.tableExists(quar_tbl):
            spark.sql(f"DELETE FROM {quar_tbl} WHERE _file_hash IN ({','.join(repr(h) for h in hashes)})")
        quarantine.write.mode("append").option("mergeSchema", "true").saveAsTable(quar_tbl)

        # ---- de-duplicate valid rows --------------------------------------------------------
        valid = df.where(F.size("dq_errors") == 0)
        w_exact = Window.partitionBy("_row_hash").orderBy("_business_date", "_source_row")
        valid = valid.withColumn("_exact_rn", F.row_number().over(w_exact))
        order_cols = ([F.col(ob).desc_nulls_last()] if ob else []) + [F.col("_business_date").desc(),
                                                                      F.col("_source_row").desc()]
        w_key = Window.partitionBy(*keys).orderBy(*order_cols)
        valid = valid.withColumn("_key_rn", F.when(F.col("_exact_rn") == 1, F.row_number().over(
            Window.partitionBy(*keys, (F.col("_exact_rn") == 1)).orderBy(*order_cols))))
        valid = valid.withColumn("_fate", F.when(F.col("_exact_rn") > 1, "exact_duplicate")
                                           .when(F.col("_key_rn") > 1, "superseded").otherwise("kept"))

        if src_name == "orders":
            valid = (valid.withColumn("order_date", F.to_date("order_ts"))
                          .withColumn("net_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(18,2)"))
                          .withColumn("is_late", F.col("order_date") < F.date_sub("_business_date", LATE_DAYS)))
            extra_cols = ["order_date", "net_amount", "is_late"]
        else:
            valid = valid.withColumn("is_late", F.lit(False))
            extra_cols = ["is_late"]

        # ---- per-file reconciliation stats ---------------------------------------------------
        rev = F.sum("net_amount") if src_name == "orders" else F.lit(0)
        vstats = (valid.groupBy("_file_name").agg(
            F.count(F.lit(1)).alias("valid_rows"),
            F.sum((F.col("_fate") == "exact_duplicate").cast("int")).alias("exact_duplicates"),
            F.sum((F.col("_fate") == "superseded").cast("int")).alias("superseded"),
            F.sum((F.col("_fate") == "kept").cast("int")).alias("kept_rows"),
            F.sum(F.col("is_late").cast("int")).alias("late_rows"),
            rev.cast("double").alias("revenue")))
        bstats = df.groupBy("_file_name").agg(F.count(F.lit(1)).alias("bronze_rows"),
                                              F.sum((F.size("dq_errors") > 0).cast("int")).alias("quarantined"))
        for r in bstats.join(vstats, "_file_name", "left").collect():
            stats_rows.append((RUN_ID, src_name, r._file_name, r.bronze_rows, r.valid_rows or 0, r.quarantined,
                               r.exact_duplicates or 0, r.superseded or 0, r.kept_rows or 0, r.late_rows or 0,
                               float(r.revenue or 0)))
        dq_frames.append(rule_counts(df, src["rules"]).withColumn("dataset", F.lit(src_name)))

        # ---- MERGE kept rows into Silver -----------------------------------------------------
        kept = (valid.where(F.col("_fate") == "kept")
                     .select(*cols.keys(), *extra_cols, "dq_warnings", "_row_hash", "_record_id", "_file_name",
                             "_file_hash", "_business_date")
                     .withColumnRenamed("_file_name", "_source_file")
                     .withColumn("_run_id", F.lit(RUN_ID))
                     .withColumn("_processed_at", F.current_timestamp()))
        if not spark.catalog.tableExists(silver_tbl):
            kept.limit(0).write.saveAsTable(silver_tbl)

        kept.createOrReplaceTempView("silver_src")
        on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        newer = (f"(s.`{ob}` > t.`{ob}` OR (s.`{ob}` = t.`{ob}` AND s._business_date >= t._business_date))"
                 if ob else "TRUE")
        # capture partitions touched BEFORE the merge (old dates/orders) for incremental Gold
        if src_name == "orders":
            touched = spark.sql(f"""
                SELECT DISTINCT 'order_date' kind, CAST(d AS STRING) value FROM (
                  SELECT s.order_date d FROM silver_src s
                  UNION SELECT t.order_date FROM {silver_tbl} t JOIN silver_src s ON {on}) x
                UNION SELECT DISTINCT 'order_id', order_id FROM silver_src""").collect()
        elif src_name == "shipments":
            touched = spark.sql("SELECT DISTINCT 'order_id' kind, order_id value FROM silver_src").collect()
        else:
            touched = spark.sql("SELECT DISTINCT 'product_sku' kind, product_sku value FROM silver_src").collect()
        affected.extend((RUN_ID, src_name, r.kind, r.value) for r in touched if r.value is not None)

        m = spark.sql(f"""MERGE INTO {silver_tbl} t USING silver_src s ON {on}
            WHEN MATCHED AND t._row_hash <> s._row_hash AND {newer} THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""").collect()
        spark.sql(f"""UPDATE {MANIFEST} SET silver_status = 'DONE', silver_run_id = '{RUN_ID}'
                      WHERE file_hash IN ({','.join(repr(h) for h in hashes)})""")
        s["rows_in"] = df.count()
        s["rows_out"] = kept.count()
        s["details"] = {"files": [p.file_name for p in pending], "merge": m[0].asDict() if m else {},
                        "mappings": [f"{x['from_column']}->{x['to_column']}" for x in mappings]}


for name in ["products", "orders", "shipments"]:  # products first: reference data
    process_source(name, cfg["sources"][name])

# COMMAND ----------

if stats_rows:
    st = (spark.createDataFrame(stats_rows, """run_id string, source string, file_name string, bronze_rows bigint,
            valid_rows bigint, quarantined bigint, exact_duplicates bigint, superseded bigint, kept_rows bigint,
            late_rows bigint, revenue double""").withColumn("processed_at", F.current_timestamp()))
    st.write.mode("append").saveAsTable(f"{CAT}.ops.silver_file_stats")
    display(st)

    recon = st.select(
        F.lit(RUN_ID).alias("run_id"), F.current_timestamp().alias("checked_at"), F.col("source").alias("dataset"),
        "file_name", F.lit("completeness").alias("check_type"), F.lit("bronze_eq_valid_plus_quarantine").alias("rule_id"),
        F.lit("error").alias("severity"),
        F.when((F.col("bronze_rows") == F.col("valid_rows") + F.col("quarantined")) &
               (F.col("valid_rows") == F.col("kept_rows") + F.col("exact_duplicates") + F.col("superseded")),
               "PASS").otherwise("FAIL").alias("status"),
        (F.col("bronze_rows") - F.col("valid_rows") - F.col("quarantined")).alias("failed_count"),
        F.col("bronze_rows").alias("total_count"),
        F.format_string("bronze=%d valid=%d quarantined=%d dups=%d superseded=%d kept=%d", "bronze_rows",
                        "valid_rows", "quarantined", "exact_duplicates", "superseded", "kept_rows").alias("details"))
    recon.write.mode("append").saveAsTable(f"{CAT}.ops.dq_results")

for d in dq_frames:
    (d.select(F.lit(RUN_ID).alias("run_id"), F.current_timestamp().alias("checked_at"), "dataset",
              F.col("_file_name").alias("file_name"), F.lit("validity").alias("check_type"), "rule_id", "severity",
              F.when(F.col("failed") == 0, "PASS").when(F.col("severity") == "warn", "WARN").otherwise("FAIL")
               .alias("status"),
              F.col("failed").cast("bigint").alias("failed_count"), F.col("total").cast("bigint").alias("total_count"),
              F.lit(None).cast("string").alias("details"))
       .write.mode("append").saveAsTable(f"{CAT}.ops.dq_results"))

if affected:
    (spark.createDataFrame(affected, "run_id string, source string, kind string, value string")
     .write.mode("append").saveAsTable(f"{CAT}.ops.affected_keys"))
print(f"files reconciled: {len(stats_rows)}, affected keys: {len(affected)}")
