"""Inspect scored outputs, quarantined DLQ records, and train-vs-stream PSI feature drift."""

from __future__ import annotations

from collections import Counter, defaultdict
import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.config import Config, load_config
from src.features import FeatureValidationError, parse_granted_permissions, parse_sensor_payload

DRIFT_FEATURES: tuple[str, ...] = (
    "sensor_consistency",
    "handshake_ms",
    "sp_var_mean",
    "retry_count",
    "process_count",
    "visible_network_count",
    "perm_count",
    "storage_free_ratio",
)


def compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10, eps: float = 1e-4) -> float:
    """Population Stability Index using training quantile bins (<0.10 OK, 0.10-0.25 WARN, >=0.25 ALERT)."""
    exp = np.asarray(expected, dtype=float)
    act = np.asarray(actual, dtype=float)
    exp = exp[np.isfinite(exp)]
    act = act[np.isfinite(act)]
    if len(exp) == 0 or len(act) == 0:
        return float("nan")

    edges = np.unique(np.quantile(exp, np.linspace(0.0, 1.0, bins + 1)))
    if len(edges) < 2:
        return 0.0 if np.allclose(act, exp[0]) else 1.0
    edges[0] = -np.inf
    edges[-1] = np.inf

    exp_pct = np.clip(np.histogram(exp, bins=edges)[0] / len(exp), eps, None)
    act_pct = np.clip(np.histogram(act, bins=edges)[0] / len(act), eps, None)
    return float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))


def _extract_monitored_series(df: pd.DataFrame) -> dict[str, np.ndarray]:
    series: dict[str, np.ndarray] = {}
    for col in DRIFT_FEATURES:
        if col == "sp_var_mean":
            vals: list[float] = []
            for raw in df.get("sensor_payload", []):
                try:
                    vals.append(parse_sensor_payload(raw)["sp_var_mean"])
                except FeatureValidationError:
                    vals.append(float("nan"))
            series[col] = np.asarray(vals, dtype=float)
        elif col == "perm_count":
            vals = []
            for raw in df.get("granted_permissions", []):
                try:
                    vals.append(parse_granted_permissions(raw)["perm_count"])
                except FeatureValidationError:
                    vals.append(float("nan"))
            series[col] = np.asarray(vals, dtype=float)
        elif col in df.columns:
            series[col] = pd.to_numeric(df[col], errors="coerce").to_numpy(dtype=float)
    return series


def compute_drift_report(train_path: Path, stream_path: Path) -> list[dict[str, Any]]:
    """Compare key numeric model drivers between training and stream datasets via PSI."""
    train_df = pd.read_csv(train_path)
    stream_df = pd.read_csv(stream_path)
    train_feats = _extract_monitored_series(train_df)
    stream_feats = _extract_monitored_series(stream_df)

    rows: list[dict[str, Any]] = []
    for col in DRIFT_FEATURES:
        if col not in train_feats or col not in stream_feats:
            continue
        exp, act = train_feats[col], stream_feats[col]
        psi = compute_psi(exp, act)
        status = "N/A" if not np.isfinite(psi) else ("OK" if psi < 0.10 else ("WARN" if psi < 0.25 else "ALERT"))
        rows.append({
            "feature": col,
            "train_mean": round(float(np.nanmean(exp)), 4),
            "stream_mean": round(float(np.nanmean(act)), 4),
            "psi": round(psi, 4) if np.isfinite(psi) else float("nan"),
            "status": status,
        })
    return rows


def inspect_outputs(cfg: Config | None = None) -> None:
    cfg = cfg or load_config()

    print("=== Scored Sessions ===")
    if cfg.output_scored_path.exists() and cfg.output_scored_path.stat().st_size > 0:
        df = pd.read_csv(cfg.output_scored_path)
        print(f"File       : {cfg.output_scored_path}")
        print(f"Total rows : {len(df)}")
        if len(df) > 0:
            scores = df["risk_score"]
            print(
                f"Risk score : min={scores.min():.4f}, median={scores.median():.4f}, "
                f"p95={scores.quantile(0.95):.4f}, max={scores.max():.4f}"
            )
            print(f"Flagged >=0.5: {(scores >= 0.5).sum()} ({(scores >= 0.5).mean():.2%})")
            print("\nTop 10 highest-risk sessions:")
            cols = ["session_id", "account_id", "event_ts", "risk_score", "model_version"]
            if "top_reasons" in df.columns:
                cols.append("top_reasons")
            print(
                df.sort_values("risk_score", ascending=False)
                .head(10)[cols]
                .fillna("")
                .to_string(index=False)
            )
    else:
        print(f"No scored output found at {cfg.output_scored_path}")

    print("\n=== Dead-Letter Queue (DLQ) ===")
    if cfg.output_dlq_path.exists() and cfg.output_dlq_path.stat().st_size > 0:
        entries = [
            json.loads(line)
            for line in cfg.output_dlq_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        print(f"File          : {cfg.output_dlq_path}")
        print(f"Total DLQ rows: {len(entries)}")
        cat_counts = Counter(e.get("error_category", "unknown") for e in entries)
        print("By category   :", dict(cat_counts))

        grouped: dict[str, list[dict]] = defaultdict(list)
        for e in entries:
            grouped[e.get("error_category", "unknown")].append(e)

        print("\nQuarantined records by error_category:")
        for category, items in grouped.items():
            fields = dict(Counter(i.get("field", "unknown") for i in items))
            print(f"  [{category}] ({len(items)} rows, fields={fields})")
            for item in items:
                print(f"    - {item.get('session_id')} ({item.get('field')}): {item.get('error_detail')}")
    else:
        print(f"No DLQ output found at {cfg.output_dlq_path}")

    print("\n=== Feature Drift (Train vs Stream PSI) ===")
    if cfg.train_data_path.exists() and cfg.stream_data_path.exists():
        drift_rows = compute_drift_report(cfg.train_data_path, cfg.stream_data_path)
        if drift_rows:
            print(pd.DataFrame(drift_rows).to_string(index=False))
            print("Thresholds: <0.10 OK | 0.10-0.25 WARN | >=0.25 ALERT")
    else:
        print("Skipped (train or stream dataset not found)")


if __name__ == "__main__":
    inspect_outputs()
