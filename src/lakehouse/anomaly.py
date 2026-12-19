"""Batch anomaly / risk scoring (pandas + scikit-learn, no Spark needed so it is unit-testable).

Inputs: one row per ingested file (batch) with the features below.
Model:  IsolationForest trained per source on a history of normal-looking batches, plus a robust
        z-score (median / MAD) per feature that explains WHICH metric drove the score.
Risk:   risk = 0.6 * isolation_risk + 0.4 * min(1, max|z| / 6)   -> 0..1
"""
import numpy as np
import pandas as pd

FEATURES = ["row_count", "dup_rate", "invalid_rate", "late_rate", "drift_cols", "revenue"]
BASELINES = {  # mean, sd of a normal day per source (synthetic)
    "orders": {"row_count": (340, 30), "dup_rate": (0.01, 0.008), "invalid_rate": (0.025, 0.01),
               "late_rate": (0.03, 0.025), "drift_cols": (0, 0), "revenue": (5_800_000, 700_000)},
    "shipments": {"row_count": (370, 35), "dup_rate": (0.008, 0.005), "invalid_rate": (0.005, 0.003),
                  "late_rate": (0.0, 0.0), "drift_cols": (0, 0), "revenue": (0, 0)},
}
ANOMALY_KINDS = ["volume_drop", "volume_spike", "invalid_spike", "dup_spike", "schema_drift"]


def generate_history(source: str, days: int = 60, anomaly_rate: float = 0.08, seed: int = 11,
                     profile: dict = None) -> pd.DataFrame:
    """Synthetic labelled batch history. label=1 rows are injected anomalies (for evaluation only).
    `profile` ({'row_count': x, 'revenue': y}) re-centres volume/revenue on a measured normal batch
    (sd = 15%, typical day-to-day variation in consumer goods sell-in)."""
    rng = np.random.default_rng(seed + (0 if source == "orders" else 1))
    base = dict(BASELINES[source])
    for k, v in (profile or {}).items():
        if v:
            base[k] = (float(v), float(v) * 0.15)
    rows = []
    for d in range(days):
        r = {f: max(rng.normal(*base[f]), 0.0) if base[f][1] else float(base[f][0]) for f in FEATURES}
        # volume and revenue move together (a big day is big in both)
        if base["row_count"][1] and base["revenue"][1]:
            r["revenue"] = max(base["revenue"][0] * r["row_count"] / base["row_count"][0]
                               * rng.normal(1.0, 0.05), 0.0)
        r["row_count"] = round(r["row_count"])
        r.update(source=source, day=d, label=0, kind="normal")
        if rng.random() < anomaly_rate:
            k = ANOMALY_KINDS[int(rng.integers(len(ANOMALY_KINDS)))]
            if k == "volume_drop":
                r["row_count"] *= 0.35
                r["revenue"] *= 0.35
            elif k == "volume_spike":
                r["row_count"] *= 2.2
                r["revenue"] *= 2.1
            elif k == "invalid_spike":
                r["invalid_rate"] = rng.uniform(0.25, 1.0)
            elif k == "dup_spike":
                r["dup_rate"] = rng.uniform(0.3, 1.0)
            else:
                r["drift_cols"] = float(rng.integers(1, 3))
                r["invalid_rate"] = rng.uniform(0.6, 1.0)
            r.update(label=1, kind=k)
        rows.append(r)
    return pd.DataFrame(rows)


def robust_z(train: pd.DataFrame, x: pd.DataFrame) -> pd.DataFrame:
    med = train[FEATURES].median()
    mad = (train[FEATURES] - med).abs().median() * 1.4826
    # floor the scale so zero-variance features (drift_cols) still react to change
    scale = np.maximum(mad.values, np.maximum(np.abs(med.values) * 0.05, 1e-3))
    return (x[FEATURES] - med.values) / scale


class BatchRiskModel:
    def __init__(self, contamination=0.08, seed=42):
        self.contamination, self.seed = contamination, seed
        self.models, self.train = {}, {}

    def fit(self, history: pd.DataFrame):
        from sklearn.ensemble import IsolationForest
        for src, g in history.groupby("source"):
            normal = g[g["label"] == 0] if "label" in g else g
            m = IsolationForest(n_estimators=200, contamination=self.contamination, random_state=self.seed)
            m.fit(normal[FEATURES].values)
            s = -m.score_samples(normal[FEATURES].values)
            self.models[src] = (m, float(np.percentile(s, 50)), float(np.percentile(s, 99)) + 1e-9)
            self.train[src] = normal
        return self

    def score(self, batches: pd.DataFrame) -> pd.DataFrame:
        out = []
        for src, g in batches.groupby("source"):
            g = g.copy()
            if src not in self.models:
                g["iso_risk"], g["z_risk"], g["risk_score"], g["top_contributors"] = 0.0, 0.0, 0.0, "[]"
                out.append(g)
                continue
            m, lo, hi = self.models[src]
            s = -m.score_samples(g[FEATURES].values.astype(float))
            iso = np.clip((s - lo) / (hi - lo), 0, 1)
            z = robust_z(self.train[src], g)
            zmax = z.abs().max(axis=1).values
            g["iso_risk"] = iso
            g["z_risk"] = np.clip(zmax / 6.0, 0, 1)
            g["risk_score"] = np.round(0.6 * iso + 0.4 * g["z_risk"], 3)
            g["top_contributors"] = [_top(zrow, frow) for (_, zrow), (_, frow) in zip(z.iterrows(), g.iterrows())]
            out.append(g)
        return pd.concat(out) if out else batches.assign(risk_score=[])


def _top(zrow, frow, k=3):
    import json
    items = sorted(zrow.items(), key=lambda kv: -abs(kv[1]))[:k]
    return json.dumps([{"feature": f, "value": round(float(frow[f]), 4), "z": round(float(z), 2)} for f, z in items])


def evaluate(history: pd.DataFrame, train_days: int, contamination=0.08, threshold=0.5) -> dict:
    """Train on early days, test on later days (time split). Returns precision/recall/F1 + counts."""
    train = history[history["day"] < train_days]
    test = history[history["day"] >= train_days]
    model = BatchRiskModel(contamination).fit(train)
    scored = model.score(test)
    pred = (scored["risk_score"] >= threshold).astype(int)
    y = scored["label"].astype(int)
    tp, fp = int(((pred == 1) & (y == 1)).sum()), int(((pred == 1) & (y == 0)).sum())
    fn, tn = int(((pred == 0) & (y == 1)).sum()), int(((pred == 0) & (y == 0)).sum())
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    return {"threshold": threshold, "tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": round(prec, 3),
            "recall": round(rec, 3), "f1": round(f1, 3), "test_batches": int(len(test)),
            "test_anomalies": int(y.sum())}


def severity(risk: float, high=0.7, medium=0.4) -> str:
    return "HIGH" if risk >= high else "MEDIUM" if risk >= medium else "LOW"
