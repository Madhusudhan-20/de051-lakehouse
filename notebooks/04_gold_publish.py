# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold (curated, incremental)
# MAGIC * `gold.daily_sales` - revenue / units by date, region, category, brand. Only the **order dates touched in this run**
# MAGIC   (including old dates of updated or late rows) are recomputed and replaced.
# MAGIC * `gold.order_fulfillment` - one row per order with shipped/delivered status and lead time; MERGE for touched orders.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

S_ORD, S_SHP, S_PRD = f"{CAT}.silver.orders", f"{CAT}.silver.shipments", f"{CAT}.silver.products"
G_SALES, G_FUL = f"{CAT}.gold.daily_sales", f"{CAT}.gold.order_fulfillment"

aff = (spark.table(f"{CAT}.ops.affected_keys").where(F.col("run_id") == RUN_ID)
       if spark.catalog.tableExists(f"{CAT}.ops.affected_keys") else None)
if aff is None or aff.limit(1).count() == 0:
    print("No Silver changes in this run - Gold untouched.")
    dbutils.notebook.exit("NO_CHANGES")

products_changed = aff.where(F.col("source") == "products").limit(1).count() > 0
dates = [r.value for r in aff.where(F.col("kind") == "order_date").select("value").distinct().collect()]
order_ids = aff.where(F.col("kind") == "order_id").select(F.col("value").alias("order_id")).distinct()

# COMMAND ----------

with logger.step("gold:daily_sales") as s:
    full = products_changed or not spark.catalog.tableExists(G_SALES)
    orders = spark.table(S_ORD)
    if not full:
        orders = orders.where(F.col("order_date").isin(dates))
    prods = (spark.table(S_PRD).select("product_sku", "category", "brand")
             if spark.catalog.tableExists(S_PRD) else None)
    j = orders.join(prods, "product_sku", "left") if prods is not None else orders.withColumn(
        "category", F.lit(None)).withColumn("brand", F.lit(None))
    sales = (j.groupBy("order_date", "region", F.coalesce("category", F.lit("UNKNOWN")).alias("category"),
                       F.coalesce("brand", F.lit("UNKNOWN")).alias("brand"))
              .agg(F.count(F.lit(1)).alias("order_lines"), F.countDistinct("order_id").alias("orders"),
                   F.sum("quantity").alias("units"), F.sum("net_amount").alias("net_revenue"),
                   F.sum(F.col("is_late").cast("int")).alias("late_lines"))
              .withColumn("_run_id", F.lit(RUN_ID)).withColumn("_updated_at", F.current_timestamp()))
    if full:
        sales.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(G_SALES)
    else:
        date_list = ",".join(f"DATE'{d}'" for d in dates) or "NULL"
        spark.sql(f"DELETE FROM {G_SALES} WHERE order_date IN ({date_list})")
        sales.write.mode("append").saveAsTable(G_SALES)
    s["rows_out"] = sales.count()
    s["details"] = {"mode": "full" if full else "incremental", "dates": sorted(dates)}

# COMMAND ----------

with logger.step("gold:order_fulfillment") as s:
    o = spark.table(S_ORD).join(order_ids, "order_id", "inner") if spark.catalog.tableExists(G_FUL) \
        else spark.table(S_ORD)
    ord_agg = o.groupBy("order_id").agg(
        F.min("order_date").alias("order_date"), F.first("region").alias("region"), F.first("channel").alias("channel"),
        F.min("order_ts").alias("order_ts"), F.sum("quantity").alias("ordered_units"),
        F.sum("net_amount").alias("order_value"))
    if spark.catalog.tableExists(S_SHP):
        shp = spark.table(S_SHP).groupBy("order_id").agg(
            F.max(F.when(F.col("event_type") == "SHIPPED", F.col("qty_shipped"))).alias("shipped_units"),
            F.min(F.when(F.col("event_type") == "SHIPPED", F.col("event_ts"))).alias("shipped_ts"),
            F.max(F.when(F.col("event_type") == "DELIVERED", F.col("event_ts"))).alias("delivered_ts"))
    else:
        shp = spark.createDataFrame([], "order_id string, shipped_units int, shipped_ts timestamp, delivered_ts timestamp")
    ful = (ord_agg.join(shp, "order_id", "left")
           .withColumn("status", F.when(F.col("delivered_ts").isNotNull() & (F.col("shipped_units") >= F.col("ordered_units")),
                                        "DELIVERED_IN_FULL")
                                  .when(F.col("delivered_ts").isNotNull(), "DELIVERED_PARTIAL")
                                  .when(F.col("shipped_ts").isNotNull(), "IN_TRANSIT").otherwise("PENDING"))
           .withColumn("lead_time_hours",
                       F.round((F.col("delivered_ts").cast("long") - F.col("order_ts").cast("long")) / 3600, 1))
           .withColumn("_run_id", F.lit(RUN_ID)).withColumn("_updated_at", F.current_timestamp()))
    if not spark.catalog.tableExists(G_FUL):
        ful.write.saveAsTable(G_FUL)
    else:
        ful.createOrReplaceTempView("ful_src")
        spark.sql(f"""MERGE INTO {G_FUL} t USING ful_src s ON t.order_id = s.order_id
                      WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    s["rows_out"] = ful.count()

display(spark.table(G_SALES).groupBy("order_date").agg(F.sum("net_revenue").alias("net_revenue"),
                                                       F.sum("order_lines").alias("lines")).orderBy("order_date"))
