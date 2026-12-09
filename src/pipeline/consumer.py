"""Redis Streams consumer group worker for session risk scoring with DLQ isolation."""

from __future__ import annotations

from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import signal
import sys
import threading
import time
from typing import Any, Callable, Iterator, Mapping

try:
    import fcntl
except ImportError:  # Windows local test runs
    fcntl = None  # type: ignore[assignment]

import joblib
import numpy as np
import pandas as pd
import redis

from src.config import Config, load_config
from src.features import ALL_FEATURE_COLS, FeatureValidationError, extract_session_features
from src.pipeline.producer import connect_redis


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("scorer")

SCORED_FIELDNAMES = [
    "session_id",
    "account_id",
    "event_ts",
    "risk_score",
    "top_reasons",
    "model_version",
    "scored_at",
]

_FILE_WRITE_LOCK = threading.Lock()


@contextmanager
def _locked_file(fh: Any) -> Iterator[None]:
    """Serialize output file header checks and batch appends across threads and processes."""
    with _FILE_WRITE_LOCK:
        if fcntl is not None:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if fcntl is not None:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _smoke_row() -> pd.DataFrame:
    row: dict[str, Any] = {col: 0.0 for col in ALL_FEATURE_COLS}
    row["connection_type"] = "wifi"
    row["os_family"] = "os_a"
    row["app_build_channel"] = "stable"
    row["ua_format"] = "fmt1"
    return pd.DataFrame([row], columns=list(ALL_FEATURE_COLS))


def load_and_validate_model(model_path: Path, meta_path: Path | None = None) -> tuple[Any, str]:
    """Fail-fast model loader and schema/smoke check run prior to consuming."""
    if not model_path.exists():
        raise RuntimeError(f"Model artifact not found: {model_path}")
    try:
        model = joblib.load(model_path)
    except Exception as exc:
        raise RuntimeError(f"Failed to load model artifact from {model_path}: {exc}") from exc

    if not hasattr(model, "predict_proba"):
        raise RuntimeError(f"Loaded object at {model_path} does not expose predict_proba")

    model_version = "unknown"
    if meta_path is not None and meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            model_version = str(meta.get("model_version", "unknown"))
            expected_cols = meta.get("feature_columns")
            if expected_cols is not None and list(expected_cols) != list(ALL_FEATURE_COLS):
                raise RuntimeError(
                    f"Feature schema mismatch between {meta_path} and src.features.ALL_FEATURE_COLS"
                )
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Corrupt model metadata JSON at {meta_path}: {exc}") from exc

    try:
        probs = model.predict_proba(_smoke_row())
        score = float(probs[0, 1])
    except Exception as exc:
        raise RuntimeError(f"Model smoke inference failed: {exc}") from exc

    if not math.isfinite(score) or not (0.0 <= score <= 1.0):
        raise RuntimeError(f"Model smoke score out of [0, 1]: {score}")

    logger.info("Loaded model '%s' (%d features) from %s", model_version, len(ALL_FEATURE_COLS), model_path)
    return model, model_version


def _parse_ingested_at(raw_ts: Any) -> datetime | None:
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _percentile(sorted_vals: list[float], q: float) -> float:
    idx = min(int(round(q * (len(sorted_vals) - 1))), len(sorted_vals) - 1)
    return sorted_vals[idx]


def _make_dlq_entry(
    session_id: str,
    category: str,
    field: str,
    detail: str,
    raw_record: Any,
    now_iso: str,
) -> dict[str, Any]:
    return {
        "session_id": session_id,
        "error_category": category,
        "field": field,
        "error_detail": detail,
        "raw_record": raw_record,
        "quarantined_at": now_iso,
    }


def _prepare_raw_message(
    raw_fields: Mapping[str, Any],
    now_iso: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any] | None]:
    """Parse stream envelope and extract features. Returns (raw_record, features, dlq_entry)."""
    envelope_sid = str(raw_fields.get("session_id", ""))
    raw_payload = raw_fields.get("payload")

    if not isinstance(raw_payload, str) or not raw_payload.strip():
        return None, None, _make_dlq_entry(
            envelope_sid,
            "invalid_stream_envelope",
            "payload",
            "Missing or empty 'payload' field in stream message",
            dict(raw_fields),
            now_iso,
        )

    try:
        raw_record = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        return None, None, _make_dlq_entry(
            envelope_sid,
            "invalid_stream_envelope",
            "payload",
            f"Corrupt JSON envelope: {exc}",
            raw_payload,
            now_iso,
        )

    if not isinstance(raw_record, dict):
        return None, None, _make_dlq_entry(
            envelope_sid,
            "invalid_stream_envelope",
            "payload",
            "Decoded payload is not a JSON object",
            raw_record,
            now_iso,
        )

    sid = str(raw_record.get("session_id") or envelope_sid)
    try:
        features = extract_session_features(raw_record)
    except FeatureValidationError as exc:
        return None, None, _make_dlq_entry(
            sid,
            exc.category,
            exc.field,
            exc.detail,
            raw_record,
            now_iso,
        )
    except Exception as exc:
        return None, None, _make_dlq_entry(
            sid,
            "unexpected_feature_error",
            "record",
            str(exc),
            raw_record,
            now_iso,
        )

    return raw_record, features, None


def _build_scored_record(
    raw_record: Mapping[str, Any],
    risk_score: float,
    model_version: str,
    now_iso: str,
    top_reasons: str = "",
) -> dict[str, Any]:
    if not math.isfinite(risk_score) or not (0.0 <= risk_score <= 1.0):
        raise ValueError(f"Non-probability risk_score={risk_score}")
    return {
        "session_id": str(raw_record["session_id"]),
        "account_id": str(raw_record["account_id"]),
        "event_ts": str(raw_record["event_ts"]),
        "risk_score": round(risk_score, 6),
        "top_reasons": top_reasons,
        "model_version": model_version,
        "scored_at": now_iso,
    }


def _predict_with_reasons(
    model: Any,
    df: pd.DataFrame,
    top_k: int = 3,
) -> tuple[np.ndarray, list[str]]:
    """Score batch and extract top-k positive log-odds feature contributions for linear pipelines."""
    steps = getattr(model, "named_steps", None)
    if not (isinstance(steps, dict) and "prep" in steps and "clf" in steps and hasattr(steps["clf"], "coef_")):
        probs = np.asarray(model.predict_proba(df)[:, 1], dtype=float)
        return probs, [""] * len(df)

    prep, clf = steps["prep"], steps["clf"]
    x_trans = prep.transform(df)
    if hasattr(x_trans, "toarray"):
        x_trans = x_trans.toarray()
    x_arr = np.asarray(x_trans, dtype=float)
    probs = np.asarray(clf.predict_proba(x_arr)[:, 1], dtype=float)

    names = [str(n).split("__", 1)[-1] for n in prep.get_feature_names_out()]
    contribs = x_arr * np.asarray(clf.coef_[0], dtype=float)
    reasons: list[str] = []
    for row in contribs:
        pos_idx = np.flatnonzero(row > 0.0)
        if len(pos_idx) == 0:
            reasons.append("")
            continue
        top_idx = pos_idx[np.argsort(row[pos_idx])[::-1][:top_k]]
        reasons.append(";".join(f"{names[i]}:+{row[i]:.2f}" for i in top_idx))
    return probs, reasons


def _score_batch_rows(
    prepared: list[tuple[dict[str, Any], dict[str, Any], str]],
    model: Any,
    model_version: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Score prepared (raw_record, features, now_iso) tuples in one batch with per-row fallback."""
    if not prepared:
        return [], []
    try:
        batch_df = pd.DataFrame([item[1] for item in prepared], columns=list(ALL_FEATURE_COLS))
        probs, reasons = _predict_with_reasons(model, batch_df)
        scored_rows = [
            _build_scored_record(raw_rec, float(prob), model_version, now_iso, top_reasons)
            for (raw_rec, _feats, now_iso), prob, top_reasons in zip(prepared, probs, reasons)
        ]
        return scored_rows, []
    except Exception:
        scored_rows: list[dict[str, Any]] = []
        dlq_rows: list[dict[str, Any]] = []
        for raw_rec, feats, now_iso in prepared:
            try:
                row_df = pd.DataFrame([feats], columns=list(ALL_FEATURE_COLS))
                probs, reasons = _predict_with_reasons(model, row_df)
                scored_rows.append(_build_scored_record(raw_rec, float(probs[0]), model_version, now_iso, reasons[0]))
            except Exception as exc:
                dlq_rows.append(
                    _make_dlq_entry(
                        str(raw_rec.get("session_id", "")),
                        "inference_error",
                        "model",
                        str(exc),
                        raw_rec,
                        now_iso,
                    )
                )
        return scored_rows, dlq_rows


def score_raw_message(
    raw_fields: Mapping[str, Any],
    model: Any,
    model_version: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Validate, extract features, and score one stream message. Returns (scored, dlq_entry)."""
    now_iso = datetime.now(timezone.utc).isoformat()
    raw_record, features, dlq_entry = _prepare_raw_message(raw_fields, now_iso)
    if dlq_entry is not None or raw_record is None or features is None:
        return None, dlq_entry

    scored_rows, dlq_rows = _score_batch_rows([(raw_record, features, now_iso)], model, model_version)
    if scored_rows:
        return scored_rows[0], None
    return None, dlq_rows[0]


def _ensure_consumer_group(client: Any, stream_key: str, group_name: str) -> None:
    try:
        client.xgroup_create(stream_key, group_name, id="0", mkstream=True)
    except redis.exceptions.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _trim_acked_stream(
    client: Any,
    stream_key: str,
    group_name: str,
    last_acked_id: str,
    maxlen: int,
) -> None:
    """Trim already-ACKed entries only when backlog exceeds maxlen, never dropping unread records."""
    if maxlen <= 0 or not hasattr(client, "xlen"):
        return
    cur_len = int(client.xlen(stream_key))
    if cur_len <= maxlen:
        return
    excess = cur_len - maxlen
    safe_max = last_acked_id
    if hasattr(client, "xpending"):
        pending_info = client.xpending(stream_key, group_name)
        min_pending = pending_info.get("min") if isinstance(pending_info, dict) else None
        if min_pending:
            safe_max = f"({min_pending}"
    if hasattr(client, "xrange") and hasattr(client, "xdel"):
        old = client.xrange(stream_key, min="-", max=safe_max, count=excess)
        if old:
            client.xdel(stream_key, *(mid for mid, _ in old))


def _load_existing_scored_ids(path: Path) -> set[str]:
    """Load already-written session_ids so PEL redelivery after SIGKILL stays idempotent."""
    if not path.exists() or path.stat().st_size == 0:
        return set()
    ids: set[str] = set()
    with path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            sid = str(row.get("session_id") or "").strip()
            if sid:
                ids.add(sid)
    return ids


def _load_existing_dlq_ids(path: Path) -> set[str]:
    if not path.exists() or path.stat().st_size == 0:
        return set()
    ids: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            sid = str(json.loads(line).get("session_id") or "").strip()
        except json.JSONDecodeError:
            continue
        if sid:
            ids.add(sid)
    return ids


def run_consumer(
    cfg: Config | None = None,
    redis_client: Any = None,
    on_batch: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, int]:
    """Consume sessions from Redis Stream, write scores, and quarantine malformed records."""
    cfg = cfg or load_config()
    model, model_version = load_and_validate_model(cfg.model_path, cfg.model_meta_path)

    client = redis_client if redis_client is not None else connect_redis(cfg)
    _ensure_consumer_group(client, cfg.stream_key, cfg.consumer_group)

    stop_requested = False

    def _handle_stop(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Received signal %s; shutting down after current batch...", signum)
        stop_requested = True

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _handle_stop)
        signal.signal(signal.SIGTERM, _handle_stop)

    cfg.output_scored_path.parent.mkdir(parents=True, exist_ok=True)
    cfg.output_dlq_path.parent.mkdir(parents=True, exist_ok=True)
    # shortcut: in-memory seen-id sets from local files; use DB upsert key at multi-node scale
    seen_scored_ids = _load_existing_scored_ids(cfg.output_scored_path)
    seen_dlq_ids = _load_existing_dlq_ids(cfg.output_dlq_path)

    scored_count = 0
    dlq_count = 0
    received_any = False
    idle_polls = 0
    stream_cursor = "0"
    t_start = time.monotonic()
    active_start: float | None = None
    active_end: float | None = None
    e2e_latencies_ms: list[float] = []
    last_msg_t = t_start
    min_idle_s = (2.0 / cfg.replay_rate_rps) if cfg.replay_rate_rps > 0 else 0.0

    with (
        cfg.output_scored_path.open("a", encoding="utf-8", newline="") as csv_f,
        cfg.output_dlq_path.open("a", encoding="utf-8") as dlq_f,
    ):
        writer = csv.DictWriter(csv_f, fieldnames=SCORED_FIELDNAMES)
        with _locked_file(csv_f):
            csv_f.seek(0, os.SEEK_END)
            if csv_f.tell() == 0:
                writer.writeheader()
                csv_f.flush()

        while not stop_requested:
            try:
                if stream_cursor == "0":
                    entries = client.xreadgroup(
                        groupname=cfg.consumer_group,
                        consumername=cfg.consumer_name,
                        streams={cfg.stream_key: "0"},
                        count=cfg.batch_size,
                    )
                    if not entries or not any(msgs for _s, msgs in entries):
                        stream_cursor = ">"
                        continue
                else:
                    entries = client.xreadgroup(
                        groupname=cfg.consumer_group,
                        consumername=cfg.consumer_name,
                        streams={cfg.stream_key: ">"},
                        count=cfg.batch_size,
                        block=cfg.poll_block_ms,
                    )
            except redis.RedisError as exc:
                logger.warning("Redis read error (%s); reconnecting...", exc)
                client = connect_redis(cfg)
                _ensure_consumer_group(client, cfg.stream_key, cfg.consumer_group)
                stream_cursor = "0"
                continue

            if not entries or not any(msgs for _s, msgs in entries):
                if cfg.drain_and_exit:
                    if not received_any:
                        if time.monotonic() - t_start >= cfg.startup_timeout_s:
                            raise RuntimeError(
                                f"No messages received within {cfg.startup_timeout_s:.1f}s startup timeout"
                            )
                        continue
                    idle_polls += 1
                    if idle_polls >= cfg.idle_exit_polls and (time.monotonic() - last_msg_t) >= min_idle_s:
                        break
                continue

            received_any = True
            idle_polls = 0
            last_msg_t = time.monotonic()
            if active_start is None:
                active_start = last_msg_t
            batch_t0 = time.perf_counter()
            batch_msgs = 0
            batch_ids: list[str] = []
            batch_ingested: list[datetime] = []
            prepared_valid: list[tuple[dict[str, Any], dict[str, Any], str]] = []
            batch_dlq: list[dict[str, Any]] = []

            for _stream_name, messages in entries:
                for msg_id, raw_fields in messages:
                    batch_msgs += 1
                    ingested_dt = _parse_ingested_at(raw_fields.get("ingested_at"))
                    if ingested_dt is not None:
                        batch_ingested.append(ingested_dt)
                    now_iso = datetime.now(timezone.utc).isoformat()
                    raw_record, features, dlq_entry = _prepare_raw_message(raw_fields, now_iso)
                    if dlq_entry is not None:
                        batch_dlq.append(dlq_entry)
                    elif raw_record is not None and features is not None:
                        prepared_valid.append((raw_record, features, now_iso))
                    batch_ids.append(msg_id)

            scored_rows, infer_dlq = _score_batch_rows(prepared_valid, model, model_version)
            new_scored: list[dict[str, Any]] = []
            for row in scored_rows:
                sid = row["session_id"]
                if sid and sid in seen_scored_ids:
                    continue
                if sid:
                    seen_scored_ids.add(sid)
                new_scored.append(row)
            scored_rows = new_scored

            all_dlq: list[dict[str, Any]] = []
            for entry in (*batch_dlq, *infer_dlq):
                sid = str(entry.get("session_id") or "")
                if sid and sid in seen_dlq_ids:
                    continue
                if sid:
                    seen_dlq_ids.add(sid)
                all_dlq.append(entry)

            if all_dlq:
                try:
                    dlq_kwargs: dict[str, Any] = {}
                    if cfg.stream_maxlen > 0:
                        dlq_kwargs = {"maxlen": cfg.stream_maxlen, "approximate": True}
                    pipe = client.pipeline(transaction=False) if hasattr(client, "pipeline") else None
                    target_client = pipe if pipe is not None else client
                    for dlq_entry in all_dlq:
                        target_client.xadd(
                            cfg.dlq_stream_key,
                            {
                                "session_id": dlq_entry["session_id"],
                                "error_category": dlq_entry["error_category"],
                                "field": dlq_entry["field"],
                                "payload": json.dumps(dlq_entry, ensure_ascii=False),
                            },
                            **dlq_kwargs,
                        )
                    if pipe is not None:
                        pipe.execute()
                except redis.RedisError as exc:
                    logger.warning("Redis DLQ publish error (%s); reconnecting...", exc)
                    client = connect_redis(cfg)
                    _ensure_consumer_group(client, cfg.stream_key, cfg.consumer_group)
                    stream_cursor = "0"
                    continue

            if scored_rows:
                with _locked_file(csv_f):
                    csv_f.seek(0, os.SEEK_END)
                    if csv_f.tell() == 0:
                        writer.writeheader()
                    writer.writerows(scored_rows)
                    csv_f.flush()
                scored_count += len(scored_rows)

            if all_dlq:
                for dlq_entry in all_dlq:
                    logger.warning(
                        "Quarantined session_id=%s category=%s field=%s detail=%s",
                        dlq_entry["session_id"],
                        dlq_entry["error_category"],
                        dlq_entry["field"],
                        dlq_entry["error_detail"],
                    )
                with _locked_file(dlq_f):
                    dlq_f.seek(0, os.SEEK_END)
                    for dlq_entry in all_dlq:
                        dlq_f.write(json.dumps(dlq_entry, ensure_ascii=False) + "\n")
                    dlq_f.flush()
                dlq_count += len(all_dlq)
            if batch_ids:
                try:
                    client.xack(cfg.stream_key, cfg.consumer_group, *batch_ids)
                    _trim_acked_stream(client, cfg.stream_key, cfg.consumer_group, batch_ids[-1], cfg.stream_maxlen)
                except redis.RedisError as exc:
                    logger.warning("Redis XACK error (%s); reconnecting...", exc)
                    client = connect_redis(cfg)
                    _ensure_consumer_group(client, cfg.stream_key, cfg.consumer_group)
                    client.xack(cfg.stream_key, cfg.consumer_group, *batch_ids)
                    _trim_acked_stream(client, cfg.stream_key, cfg.consumer_group, batch_ids[-1], cfg.stream_maxlen)
                    stream_cursor = "0"
            if batch_ingested:
                done_dt = datetime.now(timezone.utc)
                e2e_latencies_ms.extend(max((done_dt - ts).total_seconds() * 1000.0, 0.0) for ts in batch_ingested)
            active_end = time.monotonic()

            if on_batch is not None and batch_msgs > 0:
                elapsed_now = max(active_end - (active_start or t_start), 1e-6)
                batch_ms = (time.perf_counter() - batch_t0) * 1000.0
                on_batch({
                    "scored": scored_count,
                    "dlq": dlq_count,
                    "total": scored_count + dlq_count,
                    "elapsed_s": round(elapsed_now, 2),
                    "throughput_msg_s": round((scored_count + dlq_count) / elapsed_now, 1),
                    "last_batch_ms": round(batch_ms, 2),
                    "avg_msg_ms": round(batch_ms / batch_msgs, 2),
                })

    elapsed = max(time.monotonic() - t_start, 1e-6)
    active_elapsed = max((active_end - active_start) if (active_start is not None and active_end is not None) else 0.0, 1e-6)
    total = scored_count + dlq_count
    e2e_summary = ""
    if e2e_latencies_ms:
        ordered_lat = sorted(e2e_latencies_ms)
        e2e_summary = (
            f" e2e_ms(p50={_percentile(ordered_lat, 0.50):.1f},"
            f" p95={_percentile(ordered_lat, 0.95):.1f},"
            f" p99={_percentile(ordered_lat, 0.99):.1f})"
        )
    logger.info(
        "Scorer finished: scored=%d dlq=%d total=%d elapsed=%.2fs active_elapsed=%.2fs throughput=%.1f msg/s active_throughput=%.1f msg/s%s",
        scored_count,
        dlq_count,
        total,
        elapsed,
        active_elapsed,
        total / elapsed,
        total / active_elapsed,
        e2e_summary,
    )
    return {"scored": scored_count, "dlq": dlq_count, "total": total}


def main() -> None:
    try:
        run_consumer()
    except Exception as exc:
        logger.error("Scorer aborted: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
