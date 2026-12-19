# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Test evidence and record trace
# MAGIC 1. Unit tests (`tests/`) for config, anomaly model and AI guard-rails.
# MAGIC 2. Pipeline tests on the real tables: no silent loss, key uniqueness, Silver↔Gold reconciliation,
# MAGIC    **idempotency** (re-running Bronze→Silver→Gold changes nothing).
# MAGIC 3. Trace one order line from landing file → Bronze → Silver (or quarantine) → Gold.
# MAGIC Results are written to `ops.test_results`.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import importlib.util
import inspect
import json
import traceback

results = []


def record(name, ok, detail=""):
    results.append((RUN_ID, name, "PASS" if ok else "FAIL", str(detail)[:1000], now_utc()))
    print(("PASS " if ok else "FAIL ") + name, detail if not ok else "")


# ---- 1. unit tests (pytest-style functions, run without needing pytest) --------------------------
tests_dir = os.path.abspath(os.path.join(os.getcwd(), "..", "tests"))
for fname in sorted(os.listdir(tests_dir)):
    if not (fname.startswith("test_") and fname.endswith(".py")):
        continue
    spec = importlib.util.spec_from_file_location(fname[:-3], os.path.join(tests_dir, fname))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for n, fn in inspect.getmembers(mod, inspect.isfunction):
        if n.startswith("test_"):
            try:
                kwargs = {"tmp_path": __import__("pathlib").Path(f"/tmp/{n}")} if "tmp_path" in inspect.signature(fn).parameters else {}
                if kwargs:
                    kwargs["tmp_path"].mkdir(parents=True, exist_ok=True)
                fn(**kwargs)
                record(f"unit:{fname}:{n}", True)
            except Exception:  # noqa: BLE001
                record(f"unit:{fname}:{n}", False, traceback.format_exc(limit=2))

# COMMAND ----------

# ---- 2. pipeline tests ---------------------------------------------------------------------------
st = spark.sql(f"""SELECT sum(bronze_rows) b, sum(valid_rows) v, sum(quarantined) q, sum(kept_rows) k,
                   sum(exact_duplicates) d, sum(superseded) s FROM (
                     SELECT *, row_number() OVER (PARTITION BY file_name ORDER BY processed_at DESC) rn
                     FROM {CAT}.ops.silver_file_stats) WHERE rn = 1""").first()
record("no_silent_loss: bronze = valid + quarantined", st.b == st.v + st.q, st.asDict())
record("no_silent_loss: valid = kept + duplicates + superseded", st.v == st.k + st.d + st.s, st.asDict())

bronze_total = spark.sql(f"""SELECT count(*) n FROM {CAT}.bronze.orders_raw WHERE _file_hash IN
    (SELECT file_hash FROM {CAT}.ops.file_manifest WHERE status='INGESTED')""").first().n
man_total = spark.sql(f"SELECT sum(row_count) n FROM {CAT}.ops.file_manifest WHERE source='orders' AND status='INGESTED'").first().n
record("bronze rows match manifest row counts (orders)", bronze_total == man_total, f"{bronze_total} vs {man_total}")

for name, src in cfg["sources"].items():
    t = table(cfg, src["silver_table"])
    if spark.catalog.tableExists(t):
        d = spark.table(t).groupBy(*src["keys"]).count().where("count > 1").count()
        record(f"unique keys in {src['silver_table']}", d == 0, f"{d} duplicate keys")

s = spark.table(f"{CAT}.silver.orders").agg(F.count(F.lit(1)).alias("n"), F.sum("net_amount").alias("v")).first()
g = spark.table(f"{CAT}.gold.daily_sales").agg(F.sum("order_lines").alias("n"), F.sum("net_revenue").alias("v")).first()
record("silver orders reconcile to gold.daily_sales", (s.n == g.n) and (s.v == g.v), f"silver={s.asDict()} gold={g.asDict()}")

dup = spark.table(f"{CAT}.ops.file_manifest").where(F.col("status").isin("DUPLICATE_BATCH", "DUPLICATE_ACKNOWLEDGED"))
for r in dup.collect():
    n = spark.table(f"{CAT}.bronze.orders_raw").where(F.col("_source_file") == r.file_name).count()
    record(f"duplicate batch {r.file_name} kept out of bronze/silver", n == 0, f"{n} rows")

# COMMAND ----------

# ---- idempotency: re-run Bronze -> Silver -> Gold with a new run id; nothing may change ------------
def snapshot():
    return {
        "bronze_orders": spark.table(f"{CAT}.bronze.orders_raw").count(),
        "silver_orders": spark.table(f"{CAT}.silver.orders").count(),
        "silver_shipments": spark.table(f"{CAT}.silver.shipments").count(),
        "quarantine_orders": spark.table(f"{CAT}.silver.orders_quarantine").count(),
        "gold_revenue": str(spark.table(f"{CAT}.gold.daily_sales").agg(F.sum("net_revenue")).first()[0]),
        "gold_fulfillment": spark.table(f"{CAT}.gold.order_fulfillment").count(),
    }


before = snapshot()
rid = f"{RUN_ID}-idem"
# force a full replay of one already-processed file to prove MERGE / quarantine replacement are idempotent
spark.sql(f"UPDATE {CAT}.ops.file_manifest SET silver_status = 'PENDING' "
          f"WHERE file_name = 'orders_20261217.csv' AND status = 'INGESTED'")
for nb in ["02_bronze_ingest", "03_silver_transform", "04_gold_publish"]:
    dbutils.notebook.run(f"./{nb}", 600, {"run_id": rid})
after = snapshot()
record("idempotent re-run (no new files -> identical tables)", before == after, json.dumps({"before": before, "after": after}))

spark.createDataFrame(results, "run_id string, test_name string, status string, detail string, tested_at timestamp") \
     .write.mode("append").saveAsTable(f"{CAT}.ops.test_results")
display(spark.createDataFrame(results, "run_id string, test_name string, status string, detail string, tested_at timestamp"))

# COMMAND ----------

# MAGIC %md ## Trace a record: landing file → Bronze → Silver / quarantine → Gold

# COMMAND ----------

dbutils.widgets.text("trace_order_id", "")
oid = dbutils.widgets.get("trace_order_id").strip()
if not oid:  # default: an order that was corrected in a later batch (shows update handling)
    oid = spark.sql(f"""SELECT order_id FROM {CAT}.bronze.orders_raw GROUP BY order_id
                        HAVING count(DISTINCT _source_file) > 1 ORDER BY order_id LIMIT 1""").first().order_id
print("tracing", oid)

print("1) BRONZE - every raw version, with file, row number and file hash")
display(spark.sql(f"""SELECT _source_file, _source_row, order_line, quantity, unit_price, updated_ts, _rescued_data,
                      left(_file_hash, 12) file_hash, _ingest_run_id FROM {CAT}.bronze.orders_raw
                      WHERE order_id = '{oid}' ORDER BY order_line, _ingested_at"""))
print("2) QUARANTINE - versions that failed rules (if any)")
display(spark.sql(f"""SELECT _file_name, _source_row, dq_errors, _raw_quantity, _raw_unit_price FROM
                      {CAT}.silver.orders_quarantine WHERE _raw_order_id = '{oid}'"""))
print("3) SILVER - the winning version per line (latest updated_ts) and which file/run produced it")
display(spark.sql(f"""SELECT order_id, order_line, order_date, product_sku, region, quantity, unit_price, net_amount,
                      is_late, updated_ts, _source_file, _run_id FROM {CAT}.silver.orders WHERE order_id = '{oid}'"""))
print("4) GOLD - fulfillment row and the daily_sales cells this order contributes to")
display(spark.sql(f"SELECT * FROM {CAT}.gold.order_fulfillment WHERE order_id = '{oid}'"))
display(spark.sql(f"""SELECT g.* FROM {CAT}.gold.daily_sales g JOIN (
                        SELECT DISTINCT o.order_date, o.region, coalesce(p.category,'UNKNOWN') category,
                               coalesce(p.brand,'UNKNOWN') brand
                        FROM {CAT}.silver.orders o LEFT JOIN {CAT}.silver.products p USING (product_sku)
                        WHERE o.order_id = '{oid}') k USING (order_date, region, category, brand)"""))
