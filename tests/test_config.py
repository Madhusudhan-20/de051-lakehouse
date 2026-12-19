import copy
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from lakehouse.config import load_config, validate_config  # noqa: E402


def test_config_loads_and_is_valid():
    cfg = load_config()
    assert set(cfg["sources"]) == {"products", "orders", "shipments"}
    assert cfg["ai"]["model"].startswith("system.ai.")


def test_config_rejects_rule_on_unknown_column():
    cfg = copy.deepcopy(load_config())
    cfg["sources"]["orders"]["rules"].append(
        {"id": "bad_rule", "column": "nope", "type": "not_null", "severity": "error"})
    try:
        validate_config(cfg)
    except AssertionError:
        return
    raise AssertionError("invalid rule was accepted")
