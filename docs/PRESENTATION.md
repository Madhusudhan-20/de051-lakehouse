---
marp: true
paginate: true
title: DE-051 Incremental Warehouse Modernisation
style: |
  section { font-size: 24px; padding: 40px 60px; }
  section.small { font-size: 19px; }
  section.small table { font-size: 17px; }
  section.small h2 { margin-bottom: 8px; }
  section.shot { padding: 30px 40px; }
  section.shot h2 { font-size: 30px; margin: 0 0 10px 0; }
  section.shot p { font-size: 18px; margin: 6px 0 0 0; }
  img { display: block; margin: 0 auto; }
---

# DE-051 · Incremental Warehouse Modernisation
### Consumer Goods · governed incremental lakehouse on Databricks

Bronze → Silver → Gold, with built-in data quality, risk scoring, AI incident explanation and human-approved fixes

*All data is synthetic*

---

## The problem

- Nightly batch transforms are **brittle**: a renamed column or a re-sent file breaks them, or silently corrupts them
- When numbers look wrong, teams can't tell quickly:
  - **what** broke, and **which records** are affected
  - **why**: a technical glitch, bad source data, or a late upstream feed
  - whether the published figures **can be trusted**
- Fixes are made by hand on production data, with **no approval or audit trail**

**Goal:** a small platform that processes only new data, never loses or double-counts a record, explains every problem with evidence, and fixes it only after a human approves

---

<!-- _class: small -->

## Design principles: fail safely

| Situation | Outcome |
|---|---|
| A few bad rows | **Continue**: the rows are quarantined with a reason, and the rest are published |
| Unusual but valid (late orders, corrections) | **Continue and flag**: `is_late`, the latest version wins |
| Shape change, re-sent batch, missing feed | **Hold and raise an exception**: Gold keeps its last good numbers |

**Guarantees:** 1 · Never lose data  2 · Never publish bad data  3 · Never double-count  4 · Always explain  5 · Spend only when there is work

---

<!-- _class: small -->

## Architecture

```
Landing volume (CSV orders · CSV products · JSON-lines shipments)
   │  SHA-256 file manifest: once-only, duplicate-batch detection
   ▼
BRONZE  raw strings + _rescued_data + lineage (_source_file, _source_row, _file_hash)
   │  config-driven typing (try_cast) and DQ rules
   ▼
SILVER  validated · de-duplicated · MERGE (newer and different only) ──► QUARANTINE (row + failed rule ids)
   │  affected dates and orders only
   ▼
GOLD    daily_sales · order_fulfillment
   │
OPS     run_log · dq_results · file stats · exceptions · actions · batch_metrics
   ├─► Risk model (Isolation Forest + robust z)   ├─► AI explanation (ai_query, Claude Haiku)
   └─► AI/BI dashboard                            └─► Ops app / approval → dry run → execute
```

Orchestration: Lakeflow job `de051-pipeline` on serverless: actions → bronze → silver → gold → quality → anomaly → AI (one run_id per run)

---

## Orchestration: Lakeflow job `de051-pipeline`

![w:1180](img/job_graph.png)

- 7 serverless tasks, one shared `run_id`, max 1 concurrent run, 30-minute timeout
- File-arrival trigger on the landing volume (paused for the demo): compute runs only when data lands
- Defined as code (YAML / Asset Bundle `databricks.yml`) and version-controlled with the pipeline

---

<!-- _class: small -->

## Engineering highlights (55%)

- **Incremental by design:** files are tracked in a manifest; only `PENDING` files reach Silver, and Gold recomputes **only the touched dates and orders**
- **Idempotent:** Bronze and quarantine use delete-by-file-hash then append; the Silver MERGE updates only when a row is *newer and different*
- **Re-sent file under a new name:** blocked by its content hash. An Auto Loader checkpoint alone would load it twice
- **Schema drift never fails the job:** unknown columns go to `_rescued_data`, and missing ones are flagged
- **Metadata-driven quality:** 24 rules in JSON (not_null, type_valid, range, allowed, regex), each `error` or `warn`
- **Checks:** schema · completeness · validity · uniqueness · freshness · Silver↔Gold reconciliation
- **Error classes:** `TRANSIENT` (retried with backoff), `SOURCE_DATA` and `DEPENDENCY` (fail fast and raise an exception)

---

<!-- _class: small -->

## Result 1: happy path (measured)

| Metric | Value |
|---|---|
| Files ingested | 5 (products, 2× orders, 2× shipments) |
| Bronze rows | 1,554 |
| Valid / quarantined | 1,537 / **17** (bad qty, `12.5O` price with a letter O, `NRTH`, bad date, `SHIPED`, truncated JSON) |
| Exact duplicates removed / corrections applied | 8 / 10 |
| Silver order lines → Gold | 702 → 702 · **INR 12,079,215.82 = INR 12,079,215.82** |
| Late arrivals | Published on their true date (2026-12-14) |
| Exceptions / AI calls | **0 / 0**: no incident, no AI spend |
| Tests | **19 / 19 PASS**, including an idempotent replay with identical before/after |

---

<!-- _class: small -->

## Result 2: injected fault (schema drift)

Upstream renamed `quantity` → `qty_units` and added `promo_code` in `orders_20261218.csv`

| Step | What happened |
|---|---|
| Detect | Bronze: `missing=[quantity]`, `extra=[qty_units, promo_code]` → WARNING |
| Contain | 302/302 rows quarantined; **Gold not changed**; 0 rows lost |
| Quantify | **INR 5,292,400.08 revenue at risk**; risk score **1.0 (HIGH)** |
| Propose | `APPLY_SCHEMA_MAPPING qty_units → quantity` (castable ratio 1.0) |
| Explain | AI summary, grounded in evidence only |
| Dry run | 302 recoverable · INR 5.29M restored · **0 deletes** |
| Approve → execute | Silver 302 inserted from Bronze evidence; Gold recomputed **only for 2026-12-18** |
| Verify | Exception **RESOLVED**: 0 affected, INR 0 at risk |

---

<!-- _class: small -->

## Test evidence: 19 / 19 PASS (`08_tests_and_trace`, stored in `ops.test_results`)

| Test | Result |
|---|---|
| 11 unit tests: config validation, rule rejection, anomaly model, time-split evaluation, AI guard-rails, garbage-response safety, error classification, generator scenarios | PASS |
| No silent loss: bronze = valid + quarantined | PASS · 1,554 = 1,537 + 17 |
| No silent loss: valid = kept + duplicates + superseded | PASS · 1,537 = 1,519 + 8 + 10 |
| Bronze rows = manifest row counts (orders) | PASS · 732 = 732 |
| Unique business keys in silver products / orders / shipments | PASS · 0 duplicates |
| Silver orders reconcile to gold.daily_sales | PASS · 702 lines, INR 12,079,215.82 both |
| **Idempotent replay** (day-2 file forced back through Silver and Gold) | PASS · every table identical before and after |

**Found and fixed during testing:** a false anomaly on a normal day (corrections counted as duplicates; variance too tight), and a duplicate approval executed 3 times (now blocked; one execution per exception)

---

<!-- _class: small -->

## Trace a record: `SO-20261216-00021`, source to Gold

| Layer | Evidence |
|---|---|
| **Bronze** | Line 1 has qty **1** in `orders_20261216.csv` row 40, and qty **4** (correction) in `orders_20261217.csv` row 404 · `_file_hash`, `_ingest_run_id` kept |
| **Quarantine** | None: all versions passed the rules |
| **Silver** | Line 1 has qty **4**, source `orders_20261217.csv`: the latest `updated_ts` wins via MERGE |
| **Gold** | `order_fulfillment`: 35 ordered, 32 shipped, **DELIVERED_PARTIAL**, lead time 20.9 h · counted in the 2026-12-16 CENTRAL `daily_sales` cells |

Retries: Bronze and quarantine are replaced by file hash, so a crash and retry never double-loads · only `TRANSIENT` errors are retried, with backoff
Audit: every step is in `ops.run_log`, every check in `ops.dq_results`, every approval in `ops.actions`

---

<!-- _class: small -->

## Data science: batch risk score

- **Unit:** one batch (file). **Features:** row_count, dup_rate, invalid_rate, late_rate, drift_cols, revenue
- **Model:** Isolation Forest per source, trained on 60 days of history calibrated to a measured normal batch (±15% daily variation)
- **Explainable:** robust z-score (median/MAD) per feature; the top 3 drivers are stored with the score
- `risk = 0.6 · isolation_risk + 0.4 · min(1, max|z|/6)` → HIGH ≥ 0.7
- An anomaly is raised only if a metric is **≥ 3σ** off, so every alert has a nameable cause
- **Lesson learned:** an early version flagged a normal day, because corrections were counted as duplicates and the variance was too tight. We fixed the features, not the threshold

---

<!-- _class: small -->

## Data science: validation

Time split: train on days 0–39, test on days 40–59 with labelled injected anomalies, threshold 0.5

| Source | Precision | Recall | F1 | TP / FP / FN / TN |
|---|---|---|---|---|
| orders | 0.67 | **1.00** | 0.80 | 2 / 1 / 0 / 17 |
| shipments | 0.50 | **1.00** | 0.67 | 2 / 2 / 0 / 16 |

All injected anomalies are caught. False positives at 0.5 are only review-level; an exception needs ≥ 0.7 **and** a ≥ 3σ metric. The test set is small (2 anomalies per source), which is a stated limitation

**On real batches:** the normal day-1 and day-2 files stayed below HIGH (no exception), the schema-drift file scored **1.0**, and the re-sent batch scored HIGH

---

<!-- _class: small -->

## Responsible AI

- **Grounded:** the model sees only an evidence JSON built from run tables (manifest, stats, failing rules, sample synthetic rows, risk drivers)
- **Constrained:** classification ∈ {TRANSIENT, SOURCE_DATA, DEPENDENCY}; the action must be on the allow-list, otherwise it is replaced and the change is logged
- **Auditable:** prompt, model, confidence and guard-rail notes are stored with every answer
- **Never acts:** a human dry-runs and approves; one execution per exception; no action deletes data
- **Cheap and resilient:** called only for open incidents (0 calls on the happy path); falls back to a template summary if the budget runs out
- **Synthetic data only:** no customer or employee information

---

## Operations: dashboard and app

**AI/BI dashboard**
- Ops: open exceptions, revenue at risk, run health, DQ scorecard
- Quality: quarantine by rule and file, file reconciliation, batch risk scores
- Business: daily net revenue by region, units

**Ops console: Databricks App `de051-ops`** (same flow also in the `09_actions` notebook)
- Exception list, then evidence, AI explanation and risk drivers
- Quarantined records and the trace of any order from file row to Gold
- Dry run, then named approval, then execution on the next run (audited in `ops.actions`)

---

<!-- _class: shot -->

## Dashboard: Ops, pipeline health and exceptions

![h:560](img/dash_ops.png)

---

<!-- _class: shot -->

## Dashboard: Quality, rules, batch risk and reconciliation

![h:540](img/dash_quality.png)

Batch Risk sums every scoring of a file, so `orders_20261218.csv` shows its score before the fix plus its score after; each individual score is ≤ 1.0

---

<!-- _class: shot -->

## Dashboard: Quality, per-file reconciliation and failed checks

![h:520](img/dash_dq_failures.png)

`bronze = valid + quarantined` for every file · the re-sent batch was blocked (`file_not_resent`) · drift was caught (`contract_match`)

---

<!-- _class: shot -->

## Dashboard: Business, curated Gold output

![h:520](img/dash_business.png)

Net revenue by region, with Dec 14 holding late-arriving orders published on their true date · fulfillment status per order

---

<!-- _class: small -->

## Limitations and next steps

| Now | Next |
|---|---|
| File manifest + notebook pipeline | Auto Loader / Lakeflow Declarative Pipelines with expectations (keep the content hash for re-sends) |
| Bad rows quarantined, rest published | **Batch quality gate:** hold the whole file if > 20% fails |
| Reconciliation raises an exception | **Automatic Gold rollback** with `RESTORE TABLE … VERSION AS OF` |
| Synthetic model history | Train on real `ops.batch_metrics`; evaluate against generator ground truth |
| Serverless Lakeflow job, file-arrival trigger paused for the demo | Unpause the trigger; show cost per run from `system.billing` |
| Products overwritten (SCD1) | SCD2 for reference data; UC row filters and masks |

---

## Business value

- **Trust:** every published number reconciles to Silver, and every rejected row has a reason
- **Speed:** a schema change went from *silent breakage* to *detected, quantified (INR 5.29M), explained and fixed with approval* in one cycle
- **Safety:** re-sent batches can't double-count, retries can't duplicate, and nothing is deleted
- **Cost:** only new files are processed, only touched dates recomputed, and AI is called only on incidents

**Repo:** github.com/Madhusudhan-20/de051-lakehouse
