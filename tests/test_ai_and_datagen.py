import csv
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from lakehouse.ai import build_prompt, parse_response  # noqa: E402
from lakehouse.audit import classify_error  # noqa: E402
from lakehouse.datagen import generate  # noqa: E402

ALLOWED = ["APPLY_SCHEMA_MAPPING", "MANUAL_REVIEW"]


def test_parse_valid_json_inside_text():
    txt = 'Sure:\n```json\n{"summary": "x", "likely_cause": "y", "classification": "source_data", ' \
          '"recommended_action": "APPLY_SCHEMA_MAPPING", "evidence_used": ["missing_columns"], "confidence": "high"}\n```'
    out = parse_response(txt, ALLOWED, "MANUAL_REVIEW")
    assert out["classification"] == "SOURCE_DATA"
    assert out["recommended_action"] == "APPLY_SCHEMA_MAPPING"
    assert not out["guardrail_notes"]


def test_guardrail_replaces_disallowed_action():
    out = parse_response('{"summary":"s","classification":"TRANSIENT","recommended_action":"DROP TABLE"}',
                         ALLOWED, "MANUAL_REVIEW")
    assert out["recommended_action"] == "MANUAL_REVIEW"
    assert out["guardrail_notes"]


def test_garbage_response_is_safe():
    out = parse_response("I cannot help", ALLOWED, "MANUAL_REVIEW")
    assert out["recommended_action"] == "MANUAL_REVIEW" and out["classification"] == "UNKNOWN"


def test_prompt_contains_evidence_and_allowlist():
    p = build_prompt({"missing_columns": ["quantity"]}, ALLOWED)
    assert "quantity" in p and "APPLY_SCHEMA_MAPPING" in p


def test_error_classification():
    assert classify_error(TimeoutError("read timed out")) == "TRANSIENT"
    assert classify_error(Exception("[TABLE_OR_VIEW_NOT_FOUND] x")) == "DEPENDENCY"
    assert classify_error(ValueError("MALFORMED_RECORD")) == "SOURCE_DATA"


def test_generator_scenarios(tmp_path):
    base = generate(str(tmp_path), "baseline")
    assert len(base["files"]) == 5
    drift = generate(str(tmp_path), "fault_schema_drift")
    with open(os.path.join(str(tmp_path), "orders", "orders_20261218.csv"), encoding="utf-8") as f:
        header = next(csv.reader(f))
    assert "qty_units" in header and "quantity" not in header and "promo_code" in header
    assert drift["injected"]
    with open(os.path.join(str(tmp_path), "shipments", "shipments_20261217.jsonl"), encoding="utf-8") as f:
        lines = f.read().splitlines()
    bad = 0
    for line in lines:
        try:
            json.loads(line)
        except json.JSONDecodeError:
            bad += 1
    assert bad == 1  # the deliberately truncated record
