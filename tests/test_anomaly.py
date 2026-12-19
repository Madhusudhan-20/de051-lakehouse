import json
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from lakehouse.anomaly import BatchRiskModel, evaluate, generate_history, FEATURES  # noqa: E402


def _hist():
    return pd.concat([generate_history("orders", 60), generate_history("shipments", 60)])


def test_history_has_labelled_anomalies():
    h = _hist()
    assert h["label"].sum() > 0
    assert set(FEATURES) <= set(h.columns)


def test_schema_drift_batch_scores_higher_than_normal():
    h = _hist()
    model = BatchRiskModel().fit(h)
    normal = h[(h.source == "orders") & (h.label == 0)].iloc[[0]].copy()
    drift = normal.copy()
    drift["drift_cols"], drift["invalid_rate"], drift["revenue"] = 2.0, 1.0, 0.0
    s = model.score(pd.concat([normal, drift]))
    assert s["risk_score"].iloc[1] > s["risk_score"].iloc[0]
    assert s["risk_score"].iloc[1] >= 0.7
    top = json.loads(s["top_contributors"].iloc[1])
    assert top[0]["feature"] in {"drift_cols", "invalid_rate", "revenue"}


def test_time_split_evaluation_is_reasonable():
    h = _hist()
    m = evaluate(h[h.source == "orders"], train_days=40)
    assert m["test_batches"] == 20
    assert m["recall"] >= 0.5 or m["test_anomalies"] == 0
