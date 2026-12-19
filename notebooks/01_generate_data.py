# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate synthetic source files
# MAGIC Writes ERP order extracts (CSV), logistics events (JSON lines) and product master (CSV) into the landing volume.
# MAGIC
# MAGIC | scenario | what lands |
# MAGIC |---|---|
# MAGIC | `baseline` | D1 + D2 files with late arrivals, updates, duplicates and malformed values |
# MAGIC | `fault_schema_drift` | D3 orders with `quantity` renamed to `qty_units` + new `promo_code` |
# MAGIC | `fault_duplicate_batch` | D2 orders file re-sent under a new name |
# MAGIC | `fault_delayed_file` | D3 orders without the D3 shipments file |
# MAGIC
# MAGIC Run **one** fault scenario after `baseline` (drift and delayed-file both produce `orders_20261218.csv`).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from lakehouse.datagen import generate

dbutils.widgets.dropdown("scenario", "baseline",
                         ["baseline", "fault_schema_drift", "fault_duplicate_batch", "fault_delayed_file"])
scenario = dbutils.widgets.get("scenario")
result = generate(LANDING, scenario)
print(f"scenario={scenario}")
for f in result["files"]:
    print("  wrote", f)
display(spark.createDataFrame([tuple(map(str, x)) for x in result["injected"]],
                              "file string, order_id string, order_line string, injected_defect string"))
