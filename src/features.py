"""Shared feature extraction and schema-driven format validation for training and streaming."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
import re
from typing import Any, Mapping

import numpy as np
import pandas as pd


SENSOR_NAMES: tuple[str, ...] = (
    "accel",
    "baro",
    "grav",
    "gyro",
    "light",
    "mag",
    "prox",
    "rot",
)

PERMISSION_NAMES: tuple[str, ...] = (
    "accounts",
    "camera",
    "contacts",
    "loc.coarse",
    "loc.fine",
    "net.state",
    "phone.state",
    "sms",
    "storage.read",
    "wifi.state",
)

REQUIRED_NUMERIC_COLS: tuple[str, ...] = (
    "handshake_ms",
    "retry_count",
    "session_duration_s",
    "scan_duration_ms",
    "visible_network_count",
    "storage_free_ratio",
    "ram_used_ratio",
    "process_count",
    "step_ratio",
)

OPTIONAL_NUMERIC_COLS: tuple[str, ...] = (
    "sensor_consistency",
    "battery_level",
)

CATEGORICAL_FEATURE_COLS: tuple[str, ...] = (
    "connection_type",
    "os_family",
    "app_build_channel",
    "ua_format",
)

# Uniform domain bounds checked for any numeric field in the schema: (min, max_or_None).
_NUMERIC_BOUNDS: dict[str, tuple[float, float | None]] = {
    "handshake_ms": (0.0, None),
    "retry_count": (0.0, None),
    "session_duration_s": (0.0, None),
    "scan_duration_ms": (0.0, None),
    "visible_network_count": (0.0, None),
    "process_count": (0.0, None),
    "step_ratio": (0.0, 1.0),
    "storage_free_ratio": (0.0, 1.0),
    "ram_used_ratio": (0.0, 1.0),
    "sensor_consistency": (0.0, 1.0),
    "battery_level": (0.0, 1.0),
}

# Intentionally excluded columns (confirmed in EDA):
# - ua_version / ua_major: 100% constant per account_id (group-leakage fingerprint).
# - hour_of_day: random per-session offset from UTC hour.
# - noise_a: 93.8% between-account variance + strong train/stream shift.
# - noise_b, noise_c: uninformative noise.

DERIVED_NUMERIC_COLS: tuple[str, ...] = (
    "utc_hour_sin",
    "utc_hour_cos",
    "is_night_utc",
    "dow_sin",
    "dow_cos",
    "is_weekend",
    "sp_n_sensors",
    "sp_var_mean",
    "sp_var_min",
    "sp_var_max",
    "sp_var_std",
    "sp_n_total",
    "sp_n_min",
    "sp_n_mean",
    "sp_mean_abs",
    *(f"has_sensor_{name}" for name in SENSOR_NAMES),
    "perm_count",
    *(f"has_perm_{name.replace('.', '_')}" for name in PERMISSION_NAMES),
    "ua_parse_ok",
    "ua_os_mismatch",
    "ua_build_mismatch",
)

NUMERIC_FEATURE_COLS: tuple[str, ...] = (
    *REQUIRED_NUMERIC_COLS,
    *OPTIONAL_NUMERIC_COLS,
    *DERIVED_NUMERIC_COLS,
)

ALL_FEATURE_COLS: tuple[str, ...] = (
    *NUMERIC_FEATURE_COLS,
    *CATEGORICAL_FEATURE_COLS,
)

_UA_PATTERNS: tuple[tuple[str, re.Pattern[str], int, int], ...] = (
    ("fmt1", re.compile(r"^gcapp-(\d+)\.(\d+)\.(\d+)-(\w+)\s+(\w+)$"), 5, 4),
    ("fmt2", re.compile(r"^GCApp/(\d+)\.(\d+)\.(\d+)\s+\((\w+);\s*build=(\w+)\)$"), 4, 5),
    ("fmt3", re.compile(r"^(\w+)\s+GCApp\s+v(\d+)\.(\d+)\.(\d+)\s+\[(\w+)\]$"), 1, 5),
)


class FeatureValidationError(ValueError):
    """Raised when a session record violates schema, type, range, or payload format rules."""

    def __init__(self, category: str, field: str, detail: str) -> None:
        self.category = category
        self.field = field
        self.detail = detail
        super().__init__(f"{category} [{field}]: {detail}")


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, (list, tuple, dict, set)):
        return False
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str) and value.strip().lower() in {"", "nan", "null", "none"}:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _require_non_empty_str(record: Mapping[str, Any], field: str) -> str:
    val = record.get(field)
    if _is_missing(val):
        raise FeatureValidationError("missing_required_field", field, f"Field '{field}' is missing or empty")
    text = str(val).strip()
    if not text:
        raise FeatureValidationError("missing_required_field", field, f"Field '{field}' is blank")
    return text


def _parse_float(value: Any, field: str, allow_missing: bool) -> float:
    if _is_missing(value):
        if allow_missing:
            return float("nan")
        raise FeatureValidationError("missing_required_field", field, f"Required numeric '{field}' is missing")
    if isinstance(value, bool):
        raise FeatureValidationError(
            "invalid_numeric_format", field, f"Boolean '{field}'={value!r} is not numeric"
        )
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise FeatureValidationError(
            "invalid_numeric_format", field, f"Cannot parse '{field}'={value!r} as float"
        ) from exc
    if not math.isfinite(num):
        raise FeatureValidationError("invalid_numeric_format", field, f"Non-finite '{field}'={value!r}")

    if field in _NUMERIC_BOUNDS:
        lo, hi = _NUMERIC_BOUNDS[field]
        if num < lo or (hi is not None and num > hi):
            raise FeatureValidationError(
                "out_of_range_value", field, f"'{field}'={num} outside valid range [{lo}, {hi}]"
            )
    return num


def parse_event_ts(raw_ts: Any) -> dict[str, float]:
    """Parse ISO-8601 UTC timestamp into cyclical hour/day features."""
    ts_str = _require_non_empty_str({"event_ts": raw_ts}, "event_ts")
    normalized = ts_str[:-1] + "+00:00" if ts_str.endswith("Z") else ts_str
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise FeatureValidationError(
            "invalid_timestamp_format", "event_ts", f"Malformed ISO-8601 timestamp {raw_ts!r}"
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    hour_frac = dt.hour + dt.minute / 60.0 + dt.second / 3600.0
    hour_angle = 2.0 * math.pi * hour_frac / 24.0
    dow = dt.weekday()
    dow_angle = 2.0 * math.pi * dow / 7.0
    return {
        "utc_hour_sin": math.sin(hour_angle),
        "utc_hour_cos": math.cos(hour_angle),
        "is_night_utc": 1.0 if (dt.hour >= 20 or dt.hour <= 6) else 0.0,
        "dow_sin": math.sin(dow_angle),
        "dow_cos": math.cos(dow_angle),
        "is_weekend": 1.0 if dow >= 5 else 0.0,
    }


def parse_sensor_payload(raw_payload: Any) -> dict[str, float]:
    """Parse sensor JSON summary into presence flags and aggregate statistics."""
    payload_str = _require_non_empty_str({"sensor_payload": raw_payload}, "sensor_payload")
    try:
        payload = json.loads(payload_str)
    except (json.JSONDecodeError, TypeError) as exc:
        raise FeatureValidationError(
            "invalid_json_payload", "sensor_payload", "Truncated or invalid JSON"
        ) from exc

    if not isinstance(payload, dict) or len(payload) == 0:
        raise FeatureValidationError(
            "invalid_json_payload", "sensor_payload", "Payload must be a non-empty JSON object"
        )

    vars_list: list[float] = []
    n_list: list[float] = []
    abs_means: list[float] = []

    for sensor_name, stats in payload.items():
        if not isinstance(stats, dict):
            raise FeatureValidationError(
                "invalid_json_payload", "sensor_payload", f"Sensor '{sensor_name}' entry is not an object"
            )
        for req_key in ("mean", "var", "n"):
            if req_key not in stats:
                raise FeatureValidationError(
                    "invalid_json_payload", "sensor_payload", f"Sensor '{sensor_name}' missing key '{req_key}'"
                )
        mean_val = _parse_float(stats["mean"], f"sensor_payload.{sensor_name}.mean", allow_missing=False)
        var_val = _parse_float(stats["var"], f"sensor_payload.{sensor_name}.var", allow_missing=False)
        n_val = _parse_float(stats["n"], f"sensor_payload.{sensor_name}.n", allow_missing=False)
        if var_val < 0.0 or n_val < 0.0:
            raise FeatureValidationError(
                "out_of_range_value", "sensor_payload", f"Negative var/n in sensor '{sensor_name}'"
            )
        vars_list.append(var_val)
        n_list.append(n_val)
        abs_means.append(abs(mean_val))

    var_arr = np.asarray(vars_list, dtype=float)
    n_arr = np.asarray(n_list, dtype=float)
    feats: dict[str, float] = {
        "sp_n_sensors": float(len(payload)),
        "sp_var_mean": float(var_arr.mean()),
        "sp_var_min": float(var_arr.min()),
        "sp_var_max": float(var_arr.max()),
        "sp_var_std": float(var_arr.std(ddof=0)),
        "sp_n_total": float(n_arr.sum()),
        "sp_n_min": float(n_arr.min()),
        "sp_n_mean": float(n_arr.mean()),
        "sp_mean_abs": float(np.mean(abs_means)),
    }
    for name in SENSOR_NAMES:
        feats[f"has_sensor_{name}"] = 1.0 if name in payload else 0.0
    return feats


def parse_granted_permissions(raw_perms: Any) -> dict[str, float]:
    """Parse semicolon-delimited permission list into count and multi-hot flags."""
    perms_str = _require_non_empty_str({"granted_permissions": raw_perms}, "granted_permissions")
    tokens = {tok.strip().lower() for tok in perms_str.split(";") if tok.strip()}
    if not tokens:
        raise FeatureValidationError(
            "invalid_list_format", "granted_permissions", "No permissions found after splitting ';'"
        )
    feats: dict[str, float] = {"perm_count": float(len(tokens))}
    for perm in PERMISSION_NAMES:
        feats[f"has_perm_{perm.replace('.', '_')}"] = 1.0 if perm in tokens else 0.0
    return feats


def parse_client_ua(raw_ua: Any, os_family: str, app_build_channel: str) -> dict[str, Any]:
    """Normalize client_ua string format and check OS/build consistency against session columns."""
    ua_str = _require_non_empty_str({"client_ua": raw_ua}, "client_ua")
    for fmt_name, pattern, os_idx, build_idx in _UA_PATTERNS:
        match = pattern.match(ua_str)
        if match:
            ua_os = match.group(os_idx).lower()
            ua_build = match.group(build_idx).lower()
            return {
                "ua_format": fmt_name,
                "ua_parse_ok": 1.0,
                "ua_os_mismatch": 1.0 if ua_os != os_family else 0.0,
                "ua_build_mismatch": 1.0 if ua_build != app_build_channel else 0.0,
            }
    return {
        "ua_format": "other",
        "ua_parse_ok": 0.0,
        "ua_os_mismatch": 0.0,
        "ua_build_mismatch": 0.0,
    }


def extract_session_features(record: Mapping[str, Any]) -> dict[str, Any]:
    """Validate one raw session record and return an ordered model feature dict."""
    _require_non_empty_str(record, "session_id")
    _require_non_empty_str(record, "account_id")

    os_family = _require_non_empty_str(record, "os_family").lower()
    app_build_channel = _require_non_empty_str(record, "app_build_channel").lower()
    connection_type = _require_non_empty_str(record, "connection_type").lower()

    features: dict[str, Any] = {}
    for col in REQUIRED_NUMERIC_COLS:
        features[col] = _parse_float(record.get(col), col, allow_missing=False)
    for col in OPTIONAL_NUMERIC_COLS:
        features[col] = _parse_float(record.get(col), col, allow_missing=True)

    features.update(parse_event_ts(record.get("event_ts")))
    features.update(parse_sensor_payload(record.get("sensor_payload")))
    features.update(parse_granted_permissions(record.get("granted_permissions")))

    ua_feats = parse_client_ua(record.get("client_ua"), os_family, app_build_channel)
    features["ua_parse_ok"] = ua_feats["ua_parse_ok"]
    features["ua_os_mismatch"] = ua_feats["ua_os_mismatch"]
    features["ua_build_mismatch"] = ua_feats["ua_build_mismatch"]

    features["connection_type"] = connection_type
    features["os_family"] = os_family
    features["app_build_channel"] = app_build_channel
    features["ua_format"] = ua_feats["ua_format"]
    return features


def transform_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Transform a batch DataFrame using the exact single-record feature logic."""
    rows = [extract_session_features(rec) for rec in df.to_dict(orient="records")]
    return pd.DataFrame(rows, columns=list(ALL_FEATURE_COLS), index=df.index)
