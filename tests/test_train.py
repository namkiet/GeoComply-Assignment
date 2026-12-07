"""End-to-end test for model training, Group-CV metadata export, and artifact validation."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.config import Config
from src.features import ALL_FEATURE_COLS
from src.pipeline.consumer import load_and_validate_model
from src.train import MODEL_VERSION, train_and_export


def _synthetic_train_df() -> pd.DataFrame:
    rows = []
    for acct_idx in range(10):
        is_pos = acct_idx < 5
        for sess_idx in range(2):
            rows.append({
                "session_id": f"s_{acct_idx}_{sess_idx}",
                "account_id": f"acct_{acct_idx:03d}",
                "event_ts": f"2026-09-1{(acct_idx % 9) + 1}T{'22' if is_pos else '10'}:30:00Z",
                "sensor_payload": json.dumps({
                    "accel": {"mean": 0.4, "var": 0.6 if is_pos else 1.3, "n": 20},
                    "gyro": {"mean": -0.2, "var": 0.7 if is_pos else 1.2, "n": 15},
                }),
                "granted_permissions": "camera;loc.fine;sms;wifi.state" if is_pos else "wifi.state",
                "client_ua": "gcapp-6.1.0-STABLE os_a" if is_pos else "GCApp/4.0.0 (os_b; build=beta)",
                "handshake_ms": 220.0 + sess_idx * 10 if is_pos else 40.0 + sess_idx * 5,
                "retry_count": 3 if is_pos else 0,
                "sensor_consistency": None if (acct_idx == 0 and sess_idx == 0) else (0.2 if is_pos else 0.9),
                "session_duration_s": 100.0,
                "scan_duration_ms": 350.0,
                "visible_network_count": 4 if is_pos else 8,
                "battery_level": None if (acct_idx == 5 and sess_idx == 0) else 0.7,
                "storage_free_ratio": 0.45,
                "ram_used_ratio": 0.5,
                "process_count": 110 if is_pos else 70,
                "step_ratio": 0.002,
                "hour_of_day": 12,
                "connection_type": "wifi",
                "os_family": "os_a" if is_pos else "os_b",
                "app_build_channel": "stable" if is_pos else "beta",
                "noise_a": 1.0 if is_pos else -1.0,
                "noise_b": 25.0,
                "noise_c": 0.1,
                "label": 1 if is_pos else 0,
            })
    return pd.DataFrame(rows)


def test_train_and_export_roundtrip(tmp_path: Path):
    train_csv = tmp_path / "train.csv"
    _synthetic_train_df().to_csv(train_csv, index=False)

    cfg = Config(
        train_data_path=train_csv,
        stream_data_path=tmp_path / "stream.csv",
        model_path=tmp_path / "artifacts" / "model.joblib",
        model_meta_path=tmp_path / "artifacts" / "model_meta.json",
        output_scored_path=tmp_path / "scored.csv",
        output_dlq_path=tmp_path / "dlq.jsonl",
        redis_host="localhost",
        redis_port=6379,
        redis_db=0,
        stream_key="sessions:raw",
        dlq_stream_key="sessions:dlq",
        consumer_group="scorer-group",
        consumer_name="scorer-test",
        stream_maxlen=10000,
        replay_rate_rps=0.0,
        drain_and_exit=True,
        poll_block_ms=1,
        idle_exit_polls=2,
        startup_timeout_s=5.0,
        batch_size=64,
    )

    meta = train_and_export(cfg)
    assert cfg.model_path.exists()
    assert cfg.model_meta_path.exists()
    assert meta["model_version"] == MODEL_VERSION
    assert meta["feature_columns"] == list(ALL_FEATURE_COLS)
    assert len(meta["cv_group_5fold"]["per_fold"]) == 5
    assert 0.0 <= meta["cv_group_5fold"]["mean"]["pr_auc"] <= 1.0

    model, version = load_and_validate_model(cfg.model_path, cfg.model_meta_path)
    assert version == MODEL_VERSION
    assert hasattr(model, "predict_proba")
