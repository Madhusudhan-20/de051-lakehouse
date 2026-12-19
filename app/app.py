"""DE-051 Ops Console - inspect exceptions, view evidence, dry-run and approve safe actions.

Runs as a Databricks App (auth from the app's service principal) or locally with
DATABRICKS_HOST / DATABRICKS_TOKEN / DATABRICKS_WAREHOUSE_ID set.
"""
import json
import os
import uuid

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CAT = os.getenv("CATALOG", "madhusudhan_m")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
JOB_ID = os.getenv("PIPELINE_JOB_ID", "")
ALLOWED = {
    "APPLY_SCHEMA_MAPPING": "Approve a column mapping and reprocess the file (changes Silver/Gold, no deletes).",
    "REPROCESS_FILE": "Re-run Silver/Gold for one file from Bronze evidence (idempotent).",
    "ACK_DUPLICATE_BATCH": "Acknowledge the resent batch; it stays out of Silver. No data change.",
    "WAIT_AND_RERUN": "Mark as waiting for the late feed; rerun when it lands. No data change.",
    "MANUAL_REVIEW": "Route to a data steward. No automated change.",
}

st.set_page_config(page_title="DE-051 Lakehouse Ops", layout="wide")
cfg = Config()


@st.cache_resource
def conn():
    return sql.connect(server_hostname=cfg.host, http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                       credentials_provider=lambda: cfg.authenticate)


def q(query: str, params: dict = None) -> pd.DataFrame:
    with conn().cursor() as c:
        c.execute(query, params or {})
        return c.fetchall_arrow().to_pandas()


def run(stmt: str, params: dict = None):
    with conn().cursor() as c:
        c.execute(stmt, params or {})


def user_name() -> str:
    hdr = getattr(st, "context", None)
    try:
        return hdr.headers.get("X-Forwarded-Email") or hdr.headers.get("X-Forwarded-Preferred-Username") or ""
    except Exception:  # noqa: BLE001
        return ""


st.title("Consumer Goods Lakehouse · Ops Console")

# ---- health strip ------------------------------------------------------------------------------
c1, c2, c3, c4, c5 = st.columns(5)
runs = q(f"""SELECT run_id, max(ended_at) ended, sum(CASE WHEN status='FAILED' THEN 1 ELSE 0 END) failed,
             sum(CASE WHEN status='WARNING' THEN 1 ELSE 0 END) warnings FROM {CAT}.ops.run_log
             GROUP BY run_id ORDER BY ended DESC LIMIT 1""")
if not runs.empty:
    r = runs.iloc[0]
    c1.metric("Last run", "FAILED" if r.failed else ("WARN" if r.warnings else "OK"), str(r.ended)[:19])
dq = q(f"""SELECT round(100 * avg(CASE WHEN status='PASS' THEN 1.0 ELSE 0 END), 1) pass_pct FROM {CAT}.ops.dq_results
           WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {CAT}.ops.dq_results)""")
c2.metric("DQ checks passed (last run)", f"{dq.iloc[0].pass_pct}%")
ex = q(f"""SELECT count(*) n, coalesce(sum(revenue_at_risk),0) rar FROM {CAT}.ops.exceptions
           WHERE status NOT IN ('RESOLVED','ACKNOWLEDGED')""")
c3.metric("Open exceptions", int(ex.iloc[0].n))
c4.metric("Revenue at risk (INR)", f"{float(ex.iloc[0].rar):,.0f}")
quar = q(f"SELECT count(*) n FROM {CAT}.silver.orders_quarantine")
c5.metric("Quarantined order lines", int(quar.iloc[0].n))

tab_exc, tab_trace, tab_runs = st.tabs(["Exceptions", "Trace a record", "Run log"])

# ---- exceptions --------------------------------------------------------------------------------
with tab_exc:
    exc = q(f"""SELECT exception_id, exception_type, severity, status, dataset, file_name, affected_records,
                round(revenue_at_risk, 0) revenue_at_risk, round(risk_score, 3) risk_score, proposed_action, updated_at
                FROM {CAT}.ops.exceptions ORDER BY CASE WHEN status IN ('RESOLVED','ACKNOWLEDGED') THEN 1 ELSE 0 END,
                risk_score DESC NULLS LAST""")
    st.dataframe(exc, use_container_width=True, hide_index=True)
    if exc.empty:
        st.info("No exceptions. Run the pipeline with a fault scenario to see one.")
        st.stop()
    labels = {f"{r.exception_type} · {r.file_name} · {r.status}": r.exception_id for r in exc.itertuples()}
    sel = labels[st.selectbox("Inspect exception", list(labels))]
    e = q(f"SELECT * FROM {CAT}.ops.exceptions WHERE exception_id = :id", {"id": sel}).iloc[0]

    left, right = st.columns([3, 2])
    with left:
        st.subheader(f"{e.exception_type} — {e.severity}")
        st.write(f"**Dataset:** {e.dataset} · **File:** {e.file_name} · **Status:** {e.status}")
        st.write(f"**Detail:** {e.detail}")
        st.write(f"**Affected records:** {e.affected_records} · **Revenue at risk:** INR {float(e.revenue_at_risk or 0):,.0f}")
        st.markdown("#### AI incident explanation")
        if e.ai_summary:
            st.info(e.ai_summary)
            st.write(f"**Likely cause:** {e.ai_cause}")
            st.write(f"**AI classification:** {e.ai_classification} (rule engine: {e.classification}) · "
                     f"**AI suggests:** {e.ai_action} · confidence {e.ai_confidence} · model `{e.ai_model}`")
            with st.expander("Guard-rail notes and exact prompt sent to the model"):
                st.code(e.ai_guardrail_notes or "", language="json")
                st.code(e.ai_prompt or "", language="text")
        else:
            st.caption("Not yet explained (runs in pipeline step 07).")
    with right:
        st.markdown("#### Risk score")
        st.metric("risk_score", e.risk_score if e.risk_score is not None else "n/a")
        contrib = json.loads(e.risk_contributors or "[]")
        if contrib:
            st.caption("Top contributing batch metrics (robust z-score vs 60-day history)")
            st.bar_chart(pd.DataFrame(contrib).set_index("feature")["z"])
            st.dataframe(pd.DataFrame(contrib), hide_index=True)

    st.markdown("#### Evidence")
    ev = json.loads(e.evidence or "{}")
    samples = ev.pop("sample_records", None)
    st.json(ev, expanded=False)
    if samples:
        st.caption("Sample affected records (synthetic)")
        st.dataframe(pd.DataFrame(samples), hide_index=True)
    if e.dataset in ("orders", "shipments") and e.file_name and "*" not in str(e.file_name):
        qd = q(f"""SELECT * EXCEPT (_quarantined_at) FROM {CAT}.silver.{e.dataset}_quarantine
                   WHERE _file_name = :f LIMIT 200""", {"f": e.file_name})
        with st.expander(f"Quarantined records for this file ({len(qd)} shown)"):
            st.dataframe(qd, hide_index=True)

    # ---- action workflow ------------------------------------------------------------------------
    st.markdown("#### Proposed action")
    action = e.proposed_action or "MANUAL_REVIEW"
    params = json.loads(e.action_params or "{}")
    st.write(f"**{action}** — {ALLOWED.get(action, '')}")
    st.code(json.dumps(params, indent=1), language="json")
    if e.ai_action and e.ai_action != action:
        st.warning(f"AI suggested {e.ai_action}; the rule engine proposes {action}. The rule-engine action is executed.")

    hist = q(f"""SELECT action_type, status, approved_by, approved_at, executed_at, execution_result, dry_run_result
                 FROM {CAT}.ops.actions WHERE exception_id = :id ORDER BY requested_at DESC""", {"id": sel})
    if not hist.empty:
        st.caption("Action history (audit)")
        st.dataframe(hist, hide_index=True)

    if e.status in ("OPEN",):
        if st.button("1 · Dry run (no changes)"):
            preview = {"action": action, "params": params}
            if action == "APPLY_SCHEMA_MAPPING":
                rec = q(f"""SELECT count(*) quarantined,
                    sum(CASE WHEN try_cast(get_json_object(_rescued_data, '$.{params['from_column']}') AS INT) IS NOT NULL
                        THEN 1 ELSE 0 END) recoverable,
                    round(sum(try_cast(get_json_object(_rescued_data, '$.{params['from_column']}') AS INT)
                        * try_cast(_raw_unit_price AS DOUBLE)), 2) revenue_restored
                    FROM {CAT}.silver.{params['source']}_quarantine WHERE _file_name = :f""", {"f": params["file_name"]})
                preview.update(rec.iloc[0].to_dict())
                preview["changes"] = [f"add mapping {params['from_column']} -> {params['to_column']}",
                                      f"re-queue {params['file_name']} for Silver; Gold dates recomputed", "deletes: 0"]
            else:
                preview["changes"] = [ALLOWED.get(action, ""), "deletes: 0"]
            st.session_state["preview"] = {sel: preview}
        prev = st.session_state.get("preview", {}).get(sel)
        if prev:
            st.json({k: (float(v) if hasattr(v, "item") else v) for k, v in prev.items()})
            approver = st.text_input("Approver", value=user_name())
            ok = st.checkbox("I reviewed the dry run and approve this change")
            if st.button("2 · Approve", disabled=not (ok and approver)):
                aid = str(uuid.uuid4())
                run(f"""INSERT INTO {CAT}.ops.actions (action_id, exception_id, action_type, params, mode, dry_run_result,
                        status, requested_by, requested_at, approved_by, approved_at)
                        VALUES (:aid, :eid, :at, :p, 'execute', :dr, 'APPROVED', :u, current_timestamp(), :u,
                        current_timestamp())""",
                    {"aid": aid, "eid": sel, "at": action, "p": json.dumps(params),
                     "dr": json.dumps(prev, default=str), "u": approver})
                run(f"UPDATE {CAT}.ops.exceptions SET status='ACTION_APPROVED', updated_at=current_timestamp() "
                    f"WHERE exception_id = :eid", {"eid": sel})
                st.success(f"Approved ({aid[:8]}). It executes at the start of the next pipeline run.")
                st.session_state.pop("preview", None)
    if JOB_ID and st.button("Run pipeline now"):
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        r = w.jobs.run_now(job_id=int(JOB_ID))
        st.success(f"Pipeline run started: {r.run_id}")

# ---- trace ------------------------------------------------------------------------------------
with tab_trace:
    oid = st.text_input("order_id", placeholder="SO-20261216-00001")
    if oid:
        st.markdown("**Bronze (raw, every version)**")
        st.dataframe(q(f"""SELECT _source_file, _source_row, order_line, quantity, unit_price, updated_ts, _rescued_data,
                         _ingest_run_id FROM {CAT}.bronze.orders_raw WHERE order_id = :o ORDER BY _ingested_at""",
                       {"o": oid}), hide_index=True)
        st.markdown("**Quarantine**")
        st.dataframe(q(f"""SELECT _file_name, _source_row, dq_errors, _raw_quantity, _raw_unit_price
                         FROM {CAT}.silver.orders_quarantine WHERE _raw_order_id = :o""", {"o": oid}), hide_index=True)
        st.markdown("**Silver (current version)**")
        st.dataframe(q(f"""SELECT order_line, order_date, quantity, unit_price, net_amount, is_late, updated_ts,
                         _source_file, _run_id FROM {CAT}.silver.orders WHERE order_id = :o""", {"o": oid}), hide_index=True)
        st.markdown("**Gold fulfillment**")
        st.dataframe(q(f"SELECT * FROM {CAT}.gold.order_fulfillment WHERE order_id = :o", {"o": oid}), hide_index=True)

# ---- runs -------------------------------------------------------------------------------------
with tab_runs:
    st.dataframe(q(f"""SELECT run_id, step, status, rows_in, rows_out, error_class, error_message, started_at, ended_at
                     FROM {CAT}.ops.run_log ORDER BY ended_at DESC LIMIT 200"""), hide_index=True,
                 use_container_width=True)
