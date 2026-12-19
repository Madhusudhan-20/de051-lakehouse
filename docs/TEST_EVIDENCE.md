# Test evidence

All results come from the Databricks workspace (catalog `madhusudhan_m`) on 2026-12-19.
The raw results are stored in `ops.test_results`, `ops.run_log`, `ops.dq_results` and `ops.actions`.

## 1. Happy path (`run_pipeline`, run `run-20261219-070204`)

| Step | Status | Rows in → out |
|---|---|---|
| bronze: products_20261216.csv | SUCCESS | 22 → 22 |
| bronze: orders_20261216.csv | SUCCESS | 325 → 325 |
| bronze: orders_20261217.csv | SUCCESS | 407 → 407 |
| bronze: shipments_20261216.jsonl | SUCCESS | 368 → 368 |
| bronze: shipments_20261217.jsonl | SUCCESS | 432 → 432 (truncated line kept in `_rescued_data`) |
| silver: products | SUCCESS | 22 → 22 |
| silver: orders | SUCCESS | 732 → 702 |
| silver: shipments | SUCCESS | 800 → 795 |
| gold: daily_sales | SUCCESS | 120 rows (dates 2026-12-14 late arrivals, 2026-12-16, 2026-12-17) |
| gold: order_fulfillment | SUCCESS | 340 orders |
| AI incident step | NOTHING_TO_EXPLAIN | 0 exceptions, 0 AI calls |

## 2. Automated tests (`08_tests_and_trace`): 19 / 19 PASS

| Test | Result | Detail |
|---|---|---|
| 11 unit tests (config validation, rule rejection, anomaly model, time-split evaluation, AI guard-rails, garbage-response safety, error classification, generator scenarios) | PASS | `tests/` |
| No silent loss: bronze = valid + quarantined | PASS | 1,554 = 1,537 + 17 |
| No silent loss: valid = kept + duplicates + superseded | PASS | 1,537 = 1,519 + 8 + 10 |
| Bronze rows = manifest row counts (orders) | PASS | 732 = 732 |
| Unique keys in silver.products / orders / shipments | PASS | 0 duplicate keys |
| Silver orders reconcile to gold.daily_sales | PASS | 702 lines, INR 12,079,215.82 in both |
| Idempotent replay (day-2 file forced back through Silver and Gold) | PASS | bronze 732, silver 702, shipments 795, quarantine 15, gold INR 12,079,215.82, fulfillment 340: identical before and after |

## 3. Record trace: `SO-20261216-00021`

| Layer | Evidence |
|---|---|
| Bronze | Line 1 has qty 1 in `orders_20261216.csv` row 40, and qty 4 (correction) in `orders_20261217.csv` row 404. Lines 2–3 come from the day-1 file |
| Quarantine | None |
| Silver | Line 1 has qty 4, sourced from `orders_20261217.csv`: the latest `updated_ts` wins |
| Gold | order_fulfillment: 35 ordered, 32 shipped, DELIVERED_PARTIAL, lead time 20.9 h; the order contributes to the 2026-12-16 CENTRAL daily_sales cells |

## 4. Injected fault: schema drift (`fault_schema_drift`)

| Stage | Evidence |
|---|---|
| Detect | bronze `orders_20261218.csv`: WARNING, `missing=[quantity]`, `extra=[qty_units, promo_code]` |
| Contain | silver: 302 in → 0 out, all 302 quarantined; Gold unchanged (`dates: []`) |
| Exception | SCHEMA_DRIFT · HIGH · risk_score 1.0 · 302 records · INR 5,292,400.08 at risk · proposed APPLY_SCHEMA_MAPPING (castable_ratio 1.0) |
| AI summary | "The orders file dated 2026-12-18 renamed its quantity column to qty_units and added a promo_code column. All 302 rows failed the quantity check, so none were loaded (0 valid, 302 quarantined), leaving about 5.29 million INR of revenue at risk. A proposed mapping renames qty_units to quantity and can convert every value." |
| Dry run | 302 quarantined, 302 recoverable, 0 still quarantined, INR 5,292,400.08 restored, **0 deletes** |
| Approve → execute | Mapping `qty_units->quantity` applied; silver 302 inserted from Bronze evidence; Gold recomputed **only for 2026-12-18** (50 sales rows, 150 orders) |
| Verify | Exception RESOLVED: 0 affected, INR 0 at risk; AI not called again |

## 5. Risk model validation (`ops.model_eval`)

Time split: train on days 0–39, test on days 40–59 with labelled injected anomalies, threshold 0.5. The results are identical across all 4 pipeline runs (deterministic).

| Source | Precision | Recall | F1 | TP | FP | FN | TN |
|---|---|---|---|---|---|---|---|
| orders | 0.667 | 1.0 | 0.8 | 2 | 1 | 0 | 17 |
| shipments | 0.5 | 1.0 | 0.667 | 2 | 2 | 0 | 16 |

Real batches: the normal day-1 and day-2 files stayed below the HIGH threshold (no exception), and the schema-drift file scored 1.0.

## 6. Issues found and fixed during testing

| Issue | Fix |
|---|---|
| Normal day-1 batch flagged as ANOMALOUS_BATCH, because day-2 corrections were counted as duplicates | `dup_rate` now counts only exact duplicates |
| Normal day-1 batch flagged on revenue (z = −2.99), because the history variance was too tight (±8%) | History uses realistic ±15% daily variation with volume and revenue correlated; an anomaly is raised only when one metric is ≥ 3 robust SD off |
| The same approval was recorded 3 times, so it executed 3 times. The steps were idempotent and did no harm | Approval is refused when one is already pending; the executor runs one action per exception and marks the rest SKIPPED_DUPLICATE |
