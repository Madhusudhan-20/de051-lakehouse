# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze ingest (raw evidence, file-level idempotency)
# MAGIC * Every file in the landing volume is fingerprinted (SHA-256). A file is ingested **once**; a byte-identical file
# MAGIC   under a new name is recorded as `DUPLICATE_BATCH` and blocked (raw file is kept, nothing is deleted).
# MAGIC * All values land as strings; columns not in the contract are kept in `_rescued_data` (no silent loss).
# MAGIC * Schema is compared with the configured contract -> `schema_drift`, `missing_columns`, `extra_columns`.
# MAGIC * Writes are delete-then-append per file hash, so a retry after a crash never double-loads.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import hashlib
import re
from datetime import datetime

MANIFEST = f"{CAT}.ops.file_manifest"
MANIFEST_SCHEMA = spark.table(MANIFEST).schema


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def business_date(name: str):
    m = re.search(r"(\d{8})", name)
    return datetime.strptime(m.group(1), "%Y%m%d").date() if m else None


def upsert_manifest(rec: dict):
    row = {f.name: rec.get(f.name) for f in MANIFEST_SCHEMA.fields}
    spark.createDataFrame([row], MANIFEST_SCHEMA).createOrReplaceTempView("manifest_upd")
    spark.sql(f"""MERGE INTO {MANIFEST} t USING manifest_upd s ON t.file_path = s.file_path
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def read_raw(path: str, fmt: str):
    if fmt == "csv":
        return (spark.read.option("header", True).option("inferSchema", False)
                .option("mode", "PERMISSIVE").csv(path))
    return spark.read.option("primitivesAsString", True).option("mode", "PERMISSIVE").json(path)


def list_files(folder: str):
    try:
        return [f for f in dbutils.fs.ls(f"{LANDING}/{folder}") if not f.name.endswith("/")]
    except Exception as e:  # noqa: BLE001
        emit("list_failed", folder=folder, error=str(e)[:200])
        return []

# COMMAND ----------

dq_rows = []
summary = []
for src_name, src in cfg["sources"].items():
    known = {r.file_path: r for r in spark.table(MANIFEST).where(F.col("source") == src_name).collect()}
    ingested_hashes = {r.file_hash: r.file_name for r in known.values() if r.status == "INGESTED"}
    expected = list(src["columns"].keys())
    bronze_tbl = table(cfg, src["bronze_table"])

    for f in sorted(list_files(src["folder"]), key=lambda x: x.name):
        path = f.path.replace("dbfs:", "")
        prev = known.get(path)
        if prev is not None and prev.status in ("INGESTED", "DUPLICATE_BATCH", "DUPLICATE_ACKNOWLEDGED"):
            continue  # already handled -> idempotent re-run
        with logger.step(f"bronze:{src_name}:{f.name}", raise_on_error=False) as s:
            fhash = with_retry(sha256_file, path)
            rec = dict(file_path=path, source=src_name, file_name=f.name, file_hash=fhash,
                       business_date=business_date(f.name), file_size=f.size, bronze_run_id=RUN_ID,
                       ingested_at=now_utc(), schema_drift=False, missing_columns=[], extra_columns=[])
            if fhash in ingested_hashes and ingested_hashes[fhash] != f.name:
                rec.update(status="DUPLICATE_BATCH", duplicate_of=ingested_hashes[fhash], row_count=None,
                           silver_status="BLOCKED")
                upsert_manifest(rec)
                s["status"] = "WARNING"
                s["details"] = {"duplicate_of": ingested_hashes[fhash], "file_hash": fhash}
                dq_rows.append((RUN_ID, src_name, f.name, "uniqueness", "file_not_resent", "error", "FAIL", 1, 1,
                                f"byte-identical to {ingested_hashes[fhash]}"))
                summary.append((src_name, f.name, "DUPLICATE_BATCH", 0, ""))
                continue

            df = with_retry(read_raw, path, src["format"])
            cols = df.columns
            missing = [c for c in expected if c not in cols]
            extra = [c for c in cols if c not in expected]
            drift = sorted(set(missing) | (set(extra) - {"_corrupt_record"}))
            rescued = (F.to_json(F.struct(*[F.col(f"`{c}`") for c in extra])) if extra
                       else F.lit(None).cast("string"))
            out = df.select(
                *[(F.col(f"`{c}`").cast("string") if c in cols else F.lit(None).cast("string")).alias(c)
                  for c in expected],
                rescued.alias("_rescued_data"),
            )
            out = (out.withColumn("_source_row", F.monotonically_increasing_id() + 1)
                      .withColumn("_record_id", F.sha2(F.concat_ws(":", F.lit(fhash), F.col("_source_row")), 256))
                      .withColumn("_row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("~"))
                                                                           for c in expected]
                                                                    + [F.coalesce("_rescued_data", F.lit("~"))]), 256))
                      .withColumn("_source_file", F.lit(f.name))
                      .withColumn("_file_hash", F.lit(fhash))
                      .withColumn("_business_date", F.lit(rec["business_date"]).cast("date"))
                      .withColumn("_ingest_run_id", F.lit(RUN_ID))
                      .withColumn("_ingested_at", F.current_timestamp()))
            n = out.count()
            if spark.catalog.tableExists(bronze_tbl):
                spark.sql(f"DELETE FROM {bronze_tbl} WHERE _file_hash = '{fhash}'")  # retry-safe
            out.write.mode("append").option("mergeSchema", "true").saveAsTable(bronze_tbl)

            rec.update(status="INGESTED", row_count=n, schema_drift=bool(drift), missing_columns=missing,
                       extra_columns=[c for c in extra if c != "_corrupt_record"], silver_status="PENDING")
            upsert_manifest(rec)
            ingested_hashes[fhash] = f.name
            s["rows_in"] = s["rows_out"] = n
            s["details"] = {"file_hash": fhash, "missing": missing, "extra": extra}
            if drift:
                s["status"] = "WARNING"
            dq_rows.append((RUN_ID, src_name, f.name, "schema", "contract_match", "error",
                            "FAIL" if drift else "PASS", len(drift), len(expected),
                            f"missing={missing} extra={extra}"))
            summary.append((src_name, f.name, "INGESTED", n, ",".join(drift)))

# COMMAND ----------

if dq_rows:
    (spark.createDataFrame(dq_rows, "run_id string, dataset string, file_name string, check_type string, "
                                    "rule_id string, severity string, status string, failed_count bigint, "
                                    "total_count bigint, details string")
     .withColumn("checked_at", F.current_timestamp())
     .select(*[c.name for c in spark.table(f"{CAT}.ops.dq_results").schema])
     .write.mode("append").saveAsTable(f"{CAT}.ops.dq_results"))

if summary:
    display(spark.createDataFrame(summary, "source string, file string, status string, rows long, drift string"))
else:
    print("No new files - nothing to ingest (idempotent re-run).")
