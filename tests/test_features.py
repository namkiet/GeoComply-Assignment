"""Unit tests for raw column parsers, validation boundaries, and train-serve feature parity."""

from __future__ import annotations

import json
import math

import pandas as pd
import pytest

from src.features import (
    ALL_FEATURE_COLS,
    FeatureValidationError,
    extract_session_features,
    parse_client_ua,
    parse_event_ts,
    parse_granted_permissions,
    parse_sensor_payload,
    transform_dataframe,
)


def _valid_record() -> dict:
    return {
        "session_id": "s_test_001",
        "account_id": "acct_0001",
        "event_ts": "2026-09-15T22:30:00Z",
        "sensor_payload": json.dumps({
            "accel": {"mean": 0.5, "var": 1.2, "n": 20},
            "gyro": {"mean": -0.3, "var": 0.8, "n": 10},
        }),
        "granted_permissions": "camera;loc.fine;wifi.state",
        "client_ua": "gcapp-4.1.2-STABLE os_a",
        "handshake_ms": 45.2,
        "retry_count": 1,
        "sensor_consistency": 0.85,
        "session_duration_s": 120.0,
        "scan_duration_ms": 400.0,
        "visible_network_count": 6,
        "battery_level": 0.72,
        "storage_free_ratio": 0.45,
        "ram_used_ratio": 0.51,
        "process_count": 90,
        "step_ratio": 0.0002,
        "hour_of_day": 10,
        "connection_type": "wifi",
        "os_family": "os_a",
        "app_build_channel": "stable",
        "noise_a": 1.23,
        "noise_b": 45.0,
        "noise_c": -0.5,
    }


def test_client_ua_all_three_formats_and_mismatches():
    r1 = parse_client_ua("gcapp-4.0.8-STABLE os_a", "os_a", "stable")
    assert r1 == {"ua_format": "fmt1", "ua_parse_ok": 1.0, "ua_os_mismatch": 0.0, "ua_build_mismatch": 0.0}

    r2 = parse_client_ua("GCApp/3.1.1 (os_c; build=beta)", "os_c", "beta")
    assert r2 == {"ua_format": "fmt2", "ua_parse_ok": 1.0, "ua_os_mismatch": 0.0, "ua_build_mismatch": 0.0}

    r3 = parse_client_ua("OS_B GCApp v6.6.2 [internal]", "os_b", "internal")
    assert r3 == {"ua_format": "fmt3", "ua_parse_ok": 1.0, "ua_os_mismatch": 0.0, "ua_build_mismatch": 0.0}

    mismatch = parse_client_ua("GCApp/3.1.1 (os_c; build=beta)", "os_a", "stable")
    assert mismatch["ua_os_mismatch"] == 1.0
    assert mismatch["ua_build_mismatch"] == 1.0

    unknown = parse_client_ua("CustomAgent/9.9", "os_a", "stable")
    assert unknown == {"ua_format": "other", "ua_parse_ok": 0.0, "ua_os_mismatch": 0.0, "ua_build_mismatch": 0.0}

    with pytest.raises(FeatureValidationError, match="missing_required_field"):
        parse_client_ua("   ", "os_a", "stable")


def test_sensor_payload_stats_and_invalid_cases():
    feats = parse_sensor_payload(json.dumps({
        "accel": {"mean": -1.0, "var": 1.0, "n": 20},
        "rot": {"mean": 0.5, "var": 3.0, "n": 10},
    }))
    assert feats["sp_n_sensors"] == 2.0
    assert feats["sp_var_mean"] == pytest.approx(2.0)
    assert feats["sp_var_min"] == pytest.approx(1.0)
    assert feats["sp_var_max"] == pytest.approx(3.0)
    assert feats["sp_var_std"] == pytest.approx(1.0)
    assert feats["sp_n_total"] == pytest.approx(30.0)
    assert feats["sp_mean_abs"] == pytest.approx(0.75)
    assert feats["has_sensor_accel"] == 1.0
    assert feats["has_sensor_rot"] == 1.0
    assert feats["has_sensor_gyro"] == 0.0

    for bad in ['{"accel":{"mean":0.1,', "{}", '{"accel":{"mean":0.1}}']:
        with pytest.raises(FeatureValidationError, match="invalid_json_payload"):
            parse_sensor_payload(bad)

    with pytest.raises(FeatureValidationError, match="out_of_range_value"):
        parse_sensor_payload('{"accel":{"mean":0.1,"var":-0.5,"n":5}}')
    with pytest.raises(FeatureValidationError, match="invalid_numeric_format"):
        parse_sensor_payload('{"accel":{"mean":[1,2],"var":0.5,"n":5}}')


def test_granted_permissions_and_unseen_token():
    feats = parse_granted_permissions("camera;loc.fine;unknown.perm")
    assert feats["perm_count"] == 3.0
    assert feats["has_perm_camera"] == 1.0
    assert feats["has_perm_loc_fine"] == 1.0
    assert feats["has_perm_sms"] == 0.0

    with pytest.raises(FeatureValidationError, match="missing_required_field"):
        parse_granted_permissions("")


def test_event_ts_cyclical_and_night_boundaries():
    assert parse_event_ts("2026-09-01T19:59:00Z")["is_night_utc"] == 0.0
    assert parse_event_ts("2026-09-01T20:00:00Z")["is_night_utc"] == 1.0
    assert parse_event_ts("2026-09-01T06:59:59Z")["is_night_utc"] == 1.0
    assert parse_event_ts("2026-09-01T07:00:00Z")["is_night_utc"] == 0.0

    midnight = parse_event_ts("2026-09-05T00:00:00Z")  # Saturday (weekday=5)
    assert midnight["utc_hour_sin"] == pytest.approx(0.0, abs=1e-9)
    assert midnight["utc_hour_cos"] == pytest.approx(1.0, abs=1e-9)
    assert midnight["is_weekend"] == 1.0

    with pytest.raises(FeatureValidationError, match="missing_required_field"):
        parse_event_ts(None)
    with pytest.raises(FeatureValidationError, match="invalid_timestamp_format"):
        parse_event_ts("not-a-timestamp")


def test_numeric_boundaries_and_optional_nulls():
    rec = _valid_record()
    rec["sensor_consistency"] = None
    rec["battery_level"] = ""
    feats = extract_session_features(rec)
    assert math.isnan(feats["sensor_consistency"])
    assert math.isnan(feats["battery_level"])

    bad_retry = _valid_record()
    bad_retry["retry_count"] = "-"
    with pytest.raises(FeatureValidationError, match="invalid_numeric_format"):
        extract_session_features(bad_retry)

    bad_proc = _valid_record()
    bad_proc["process_count"] = "corrupt"
    with pytest.raises(FeatureValidationError, match="invalid_numeric_format"):
        extract_session_features(bad_proc)

    bad_hs = _valid_record()
    bad_hs["handshake_ms"] = float("nan")
    with pytest.raises(FeatureValidationError, match="missing_required_field"):
        extract_session_features(bad_hs)

    bad_opt = _valid_record()
    bad_opt["battery_level"] = 1.5
    with pytest.raises(FeatureValidationError, match="out_of_range_value"):
        extract_session_features(bad_opt)

    bad_ram = _valid_record()
    bad_ram["ram_used_ratio"] = -0.1
    with pytest.raises(FeatureValidationError, match="out_of_range_value"):
        extract_session_features(bad_ram)

    bad_bool = _valid_record()
    bad_bool["handshake_ms"] = True
    with pytest.raises(FeatureValidationError, match="invalid_numeric_format"):
        extract_session_features(bad_bool)

    bad_na_opt = _valid_record()
    bad_na_opt["battery_level"] = "N/A"
    with pytest.raises(FeatureValidationError, match="invalid_numeric_format"):
        extract_session_features(bad_na_opt)


def test_train_serve_feature_parity():
    r1 = _valid_record()
    r2 = _valid_record()
    r2["session_id"] = "s_test_002"
    r2["sensor_consistency"] = None
    r2["client_ua"] = "OS_B GCApp v5.0.0 [beta]"
    r2["os_family"] = "os_b"
    r2["app_build_channel"] = "beta"

    df = pd.DataFrame([r1, r2])
    batch = transform_dataframe(df)
    assert list(batch.columns) == list(ALL_FEATURE_COLS)

    for idx, rec in enumerate([r1, r2]):
        single = extract_session_features(rec)
        for col in ALL_FEATURE_COLS:
            b_val, s_val = batch.iloc[idx][col], single[col]
            if isinstance(s_val, float) and math.isnan(s_val):
                assert pd.isna(b_val)
            else:
                assert b_val == s_val
