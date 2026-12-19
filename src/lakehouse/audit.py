"""Structured run logging, error classification and safe retries."""
import json
import logging
import re
import time
from contextlib import contextmanager
from datetime import datetime, timezone

log = logging.getLogger("lakehouse")
if not log.handlers:
    h = logging.StreamHandler()
    h.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(h)
    log.setLevel(logging.INFO)

TRANSIENT_PATTERNS = r"timed? ?out|temporar|throttl|429|503|connection (reset|refused)|too many requests|IOException"
DEPENDENCY_PATTERNS = r"TABLE_OR_VIEW_NOT_FOUND|PATH_NOT_FOUND|does not exist|No such file|FileNotFound|SCHEMA_NOT_FOUND"
SOURCE_PATTERNS = r"MALFORMED|parse|cast|schema mismatch|SCHEMA_DRIFT|corrupt"


def classify_error(err) -> str:
    """Separate transient technical issues from source-data and dependency problems."""
    msg = f"{type(err).__name__}: {err}"
    if re.search(TRANSIENT_PATTERNS, msg, re.I):
        return "TRANSIENT"
    if re.search(DEPENDENCY_PATTERNS, msg, re.I):
        return "DEPENDENCY"
    if re.search(SOURCE_PATTERNS, msg, re.I):
        return "SOURCE_DATA"
    return "UNKNOWN"


def with_retry(fn, *args, attempts: int = 3, base_delay: float = 2.0, **kwargs):
    """Retry only TRANSIENT failures with exponential backoff. Callers must be idempotent."""
    for i in range(1, attempts + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:  # noqa: BLE001
            cls = classify_error(e)
            if cls != "TRANSIENT" or i == attempts:
                raise
            delay = base_delay * (2 ** (i - 1))
            emit("retry", attempt=i, delay_s=delay, error_class=cls, error=str(e)[:300])
            time.sleep(delay)


def now_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def emit(event: str, **fields):
    """One JSON log line per event (visible in notebook/job output)."""
    log.info(json.dumps({"ts": now_utc().isoformat(), "event": event, **fields}, default=str))


class RunLogger:
    """Writes one row per pipeline step to ops.run_log."""

    SCHEMA = ("run_id string, step string, status string, started_at timestamp, ended_at timestamp, "
              "rows_in bigint, rows_out bigint, error_class string, error_message string, details string")

    def __init__(self, spark, cfg, run_id: str):
        self.spark, self.cfg, self.run_id = spark, cfg, run_id
        self.table = f"{cfg['catalog']}.ops.run_log"

    def write(self, step, status, started_at, rows_in=None, rows_out=None, error_class=None,
              error_message=None, details=None):
        row = [(self.run_id, step, status, started_at, now_utc(),
                None if rows_in is None else int(rows_in), None if rows_out is None else int(rows_out),
                error_class, (error_message or "")[:2000] or None,
                json.dumps(details or {}, default=str))]
        self.spark.createDataFrame(row, self.SCHEMA).write.mode("append").saveAsTable(self.table)
        emit("step", run_id=self.run_id, step=step, status=status, rows_in=rows_in, rows_out=rows_out,
             error_class=error_class, details=details)

    @contextmanager
    def step(self, name: str, raise_on_error: bool = True):
        """Usage: with logger.step('bronze:orders') as s: ...; s['rows_in']=...; s['details']={...}"""
        started = now_utc()
        ctx = {"rows_in": None, "rows_out": None, "details": {}, "status": "SUCCESS"}
        try:
            yield ctx
        except Exception as e:  # noqa: BLE001
            self.write(name, "FAILED", started, ctx["rows_in"], ctx["rows_out"], classify_error(e), str(e),
                       ctx["details"])
            if raise_on_error:
                raise
            return
        self.write(name, ctx["status"], started, ctx["rows_in"], ctx["rows_out"], details=ctx["details"])
