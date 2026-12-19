"""Load and validate the metadata-driven pipeline configuration."""
import json
import os

_HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_PATH = os.path.normpath(os.path.join(_HERE, "..", "..", "conf", "pipeline_config.json"))

RULE_TYPES = {"not_null", "type_valid", "range", "allowed", "regex"}
SEVERITIES = {"error", "warn"}


def load_config(path: str = DEFAULT_PATH) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    validate_config(cfg)
    return cfg


def validate_config(cfg: dict) -> None:
    """Fail fast on a broken config instead of silently skipping checks."""
    assert cfg.get("catalog"), "catalog is required"
    ids = set()
    for name, src in cfg["sources"].items():
        cols = src["columns"]
        for k in src["keys"]:
            assert k in cols, f"{name}: key {k} not in columns"
        if src.get("order_by"):
            assert src["order_by"] in cols, f"{name}: order_by not in columns"
        for r in src["rules"]:
            assert r["id"] not in ids, f"duplicate rule id {r['id']}"
            ids.add(r["id"])
            assert r["type"] in RULE_TYPES, f"{r['id']}: unknown rule type {r['type']}"
            assert r["severity"] in SEVERITIES, f"{r['id']}: bad severity"
            assert r["column"] in cols, f"{r['id']}: column {r['column']} not in {name}"
            if r["type"] == "range":
                assert "min" in r and "max" in r, f"{r['id']}: range needs min/max"
            if r["type"] == "allowed":
                assert r.get("values"), f"{r['id']}: allowed needs values"
            if r["type"] == "regex":
                assert r.get("pattern"), f"{r['id']}: regex needs pattern"


def table(cfg: dict, name: str) -> str:
    """Fully qualified table name, e.g. table(cfg, 'ops.run_log')."""
    return f"{cfg['catalog']}.{name}"
