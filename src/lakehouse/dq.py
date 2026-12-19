"""Metadata-driven typing and data-quality rules (PySpark).

Bronze keeps every value as a string. Silver adds a typed column next to the raw one
(`_raw_<col>` -> `<col>`) so a failed cast is visible as a rule breach, never as a silent NULL.
"""
from pyspark.sql import functions as F


def raw(c: str) -> str:
    return f"_raw_{c}"


def apply_mappings(df, mappings):
    """Apply approved schema mappings: fill a missing column from the rescued JSON of a renamed one."""
    for m in mappings:
        src, dst = m["from_column"], m["to_column"]
        df = df.withColumn(dst, F.coalesce(F.col(dst), F.get_json_object(F.col("_rescued_data"), f"$.{src}")))
    return df


def add_typed_columns(df, columns: dict):
    """For each configured column keep `_raw_<c>` (trimmed string) and add typed `<c>` via try_cast."""
    for c, t in columns.items():
        df = df.withColumn(raw(c), F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))
    for c, t in columns.items():
        if t == "string":
            df = df.withColumn(c, F.col(raw(c)))
        else:
            df = df.withColumn(c, F.expr(f"try_cast(`{raw(c)}` AS {t})"))
    return df


def rule_failed(rule: dict):
    """Boolean column: True when the row FAILS the rule."""
    c, t = rule["column"], rule["type"]
    if t == "not_null":
        return F.col(raw(c)).isNull()
    if t == "type_valid":
        return F.col(raw(c)).isNotNull() & F.col(c).isNull()
    if t == "range":
        return F.col(c).isNotNull() & ((F.col(c) < F.lit(rule["min"])) | (F.col(c) > F.lit(rule["max"])))
    if t == "allowed":
        return F.col(c).isNotNull() & ~F.col(c).isin(rule["values"])
    if t == "regex":
        return F.col(raw(c)).isNotNull() & ~F.col(raw(c)).rlike(rule["pattern"])
    raise ValueError(f"unknown rule type {t}")


def _failed_ids(rules):
    if not rules:
        return F.array().cast("array<string>")
    arr = F.array(*[F.when(rule_failed(r), F.lit(r["id"])) for r in rules])
    return F.filter(arr, lambda x: x.isNotNull())


def evaluate_rules(df, rules):
    """Adds dq_errors / dq_warnings arrays of failed rule ids."""
    errs = [r for r in rules if r["severity"] == "error"]
    warns = [r for r in rules if r["severity"] == "warn"]
    return (df.withColumn("dq_errors", _failed_ids(errs))
              .withColumn("dq_warnings", _failed_ids(warns)))


def rule_counts(df, rules, group_col="_file_name"):
    """Failed-row count per rule per file, as a long DataFrame (file, rule_id, severity, failed, total)."""
    exprs = [F.count(F.lit(1)).alias("total")]
    for r in rules:
        col = "dq_errors" if r["severity"] == "error" else "dq_warnings"
        exprs.append(F.sum(F.array_contains(F.col(col), r["id"]).cast("int")).alias(r["id"]))
    wide = df.groupBy(group_col).agg(*exprs)
    stack = ", ".join(f"'{r['id']}', `{r['id']}`" for r in rules)
    long = wide.selectExpr(group_col, "total", f"stack({len(rules)}, {stack}) as (rule_id, failed)")
    sev = {r["id"]: r["severity"] for r in rules}
    sev_map = F.create_map(*[x for k, v in sev.items() for x in (F.lit(k), F.lit(v))])
    return long.withColumn("severity", sev_map[F.col("rule_id")])
