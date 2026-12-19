-- DE-051 Ops & Business dashboard (AI/BI Dashboard / Databricks SQL)
-- Create a dashboard, add each query below as a dataset, and use the suggested visual.

-- 1. Pipeline health by run (stacked bar: run_id x status count)
SELECT run_id, min(started_at) started, status, count(*) steps,
       sum(coalesce(rows_out, 0)) rows_out
FROM madhusudhan_m.ops.run_log
GROUP BY run_id, status
ORDER BY started DESC;

-- 2. Data-quality scorecard, latest result per check (table / heatmap: check_type x status)
SELECT check_type, rule_id, dataset, file_name, status, failed_count, total_count,
       round(100 * failed_count / nullif(total_count, 0), 2) failed_pct, details, checked_at
FROM (SELECT *, row_number() OVER (PARTITION BY check_type, rule_id, dataset, coalesce(file_name, '')
                                   ORDER BY checked_at DESC) rn
      FROM madhusudhan_m.ops.dq_results)
WHERE rn = 1
ORDER BY CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, check_type;

-- 3. Quarantined records by rule and file (bar)
SELECT _file_name AS file_name, rule_id, count(*) records
FROM madhusudhan_m.silver.orders_quarantine LATERAL VIEW explode(dq_errors) e AS rule_id
GROUP BY ALL
UNION ALL
SELECT _file_name, rule_id, count(*)
FROM madhusudhan_m.silver.shipments_quarantine LATERAL VIEW explode(dq_errors) e AS rule_id
GROUP BY ALL;

-- 4. File reconciliation (table): bronze = valid + quarantined; valid = kept + duplicates + superseded
SELECT source, file_name, bronze_rows, valid_rows, quarantined, exact_duplicates, superseded, kept_rows, late_rows,
       round(revenue, 0) revenue, processed_at
FROM (SELECT *, row_number() OVER (PARTITION BY file_name ORDER BY processed_at DESC) rn
      FROM madhusudhan_m.ops.silver_file_stats)
WHERE rn = 1 ORDER BY file_name;

-- 5. Exceptions and business impact (counters + table)
SELECT exception_type, severity, status, dataset, file_name, affected_records,
       round(revenue_at_risk, 0) revenue_at_risk_inr, round(risk_score, 3) risk_score, proposed_action, ai_summary
FROM madhusudhan_m.ops.exceptions
ORDER BY CASE WHEN status IN ('RESOLVED', 'ACKNOWLEDGED') THEN 1 ELSE 0 END, risk_score DESC NULLS LAST;

-- 6. Batch anomaly scores (bar: file_name x risk_score, colour by severity)
SELECT file_name, source, risk_score, severity, row_count, dup_rate, invalid_rate, late_rate, drift_cols,
       round(revenue, 0) revenue, top_contributors, scored_at
FROM madhusudhan_m.ops.batch_metrics ORDER BY scored_at DESC;

-- 7. Model validation (table)
SELECT source, metrics:precision::double precision, metrics:recall::double recall, metrics:f1::double f1,
       metrics:test_batches::int test_batches, metrics:test_anomalies::int test_anomalies, evaluated_at
FROM madhusudhan_m.ops.model_eval
QUALIFY row_number() OVER (PARTITION BY source ORDER BY evaluated_at DESC) = 1;

-- 8. Business output: daily net revenue by region (line / bar)
SELECT order_date, region, sum(net_revenue) net_revenue, sum(units) units, sum(late_lines) late_lines
FROM madhusudhan_m.gold.daily_sales GROUP BY ALL ORDER BY order_date, region;

-- 9. Fulfillment status (pie / bar)
SELECT order_date, status, count(*) orders, round(avg(lead_time_hours), 1) avg_lead_time_h
FROM madhusudhan_m.gold.order_fulfillment GROUP BY ALL ORDER BY order_date, status;
