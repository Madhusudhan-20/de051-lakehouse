"""Grounded AI incident explanation: prompt building, response parsing and guardrails.

The model only sees the evidence JSON assembled from run tables. Its suggested action is
mapped onto an allow-list; it can never execute anything (a human approves in the app).
"""
import json
import re

PROMPT_TEMPLATE = """You are a data-platform incident assistant for a consumer goods lakehouse.
Explain the incident using ONLY the evidence JSON below. Do not invent numbers, tables, files or causes
that are not in the evidence. Quote the metric names and values you rely on.

Classify the root cause as exactly one of:
- TRANSIENT (temporary technical failure, safe to retry)
- SOURCE_DATA (the delivered data itself is wrong or changed shape)
- DEPENDENCY (an upstream file/table/system is missing or late)

Choose recommended_action from this list only: {actions}

Return ONLY a JSON object, no markdown, with keys:
"summary" (<= 60 words, plain English for a business user),
"likely_cause" (<= 40 words),
"classification",
"recommended_action",
"evidence_used" (list of metric names you cited),
"confidence" ("high" | "medium" | "low").

EVIDENCE:
{evidence}
"""


def build_prompt(evidence: dict, allowed_actions) -> str:
    return PROMPT_TEMPLATE.format(actions=", ".join(allowed_actions),
                                  evidence=json.dumps(evidence, indent=1, default=str)[:12000])


def parse_response(text: str, allowed_actions, fallback_action: str) -> dict:
    """Parse model JSON defensively; enforce the action allow-list and classification enum."""
    data = {}
    if text:
        m = re.search(r"\{.*\}", text, re.S)
        if m:
            try:
                data = json.loads(m.group(0))
            except json.JSONDecodeError:
                data = {}
    out = {
        "summary": str(data.get("summary") or "").strip()[:600],
        "likely_cause": str(data.get("likely_cause") or "").strip()[:400],
        "classification": str(data.get("classification") or "").upper(),
        "recommended_action": str(data.get("recommended_action") or "").upper(),
        "evidence_used": data.get("evidence_used") or [],
        "confidence": str(data.get("confidence") or "low").lower(),
        "guardrail_notes": [],
    }
    if out["classification"] not in {"TRANSIENT", "SOURCE_DATA", "DEPENDENCY"}:
        out["guardrail_notes"].append(f"invalid classification '{out['classification']}' -> UNKNOWN")
        out["classification"] = "UNKNOWN"
    if out["recommended_action"] not in allowed_actions:
        out["guardrail_notes"].append(f"action '{out['recommended_action']}' not allowed -> {fallback_action}")
        out["recommended_action"] = fallback_action
    if not out["summary"]:
        out["guardrail_notes"].append("empty/unparseable model response")
    return out


def template_summary(exc: dict) -> dict:
    """Deterministic fallback when the AI budget is exhausted or the call fails."""
    return {
        "summary": (f"{exc['exception_type']} on {exc['dataset']} ({exc.get('file_name') or 'n/a'}): "
                    f"{exc.get('affected_records', 0)} records affected, est. revenue at risk "
                    f"{exc.get('revenue_at_risk', 0)}."),
        "likely_cause": exc.get("detail", ""),
        "classification": exc.get("classification", "UNKNOWN"),
        "recommended_action": exc.get("proposed_action", "MANUAL_REVIEW"),
        "evidence_used": [], "confidence": "n/a", "guardrail_notes": ["template fallback (no AI call)"],
    }
