# Databricks notebook source
# Shared bootstrap: import the repo package, load config, resolve the run id.
import os
import sys
from datetime import datetime, timezone

_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if _src not in sys.path:
    sys.path.insert(0, _src)

import importlib
import lakehouse.config, lakehouse.audit, lakehouse.dq, lakehouse.anomaly, lakehouse.ai, lakehouse.datagen  # noqa: E401
for _m in (lakehouse.config, lakehouse.audit, lakehouse.dq, lakehouse.anomaly, lakehouse.ai, lakehouse.datagen):
    importlib.reload(_m)

from pyspark.sql import functions as F, Window  # noqa: E402
from lakehouse.config import load_config, table  # noqa: E402
from lakehouse.audit import RunLogger, emit, with_retry, classify_error, now_utc  # noqa: E402

cfg = load_config()
CAT = cfg["catalog"]
LANDING = cfg["landing_volume"]

dbutils.widgets.text("run_id", "")
RUN_ID = dbutils.widgets.get("run_id").strip() or f"manual-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}"
logger = RunLogger(spark, cfg, RUN_ID)
print(f"catalog={CAT} run_id={RUN_ID}")
