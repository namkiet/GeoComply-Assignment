"""Unit and integration tests for Redis Streams producer, scorer consumer, and failure modes."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import replace
import json
from pathlib import Path
import socket
import threading
import time
from typing import Any

import joblib
import numpy as np
import pandas as pd
import pytest
import redis

from src.config import Config, load_config
from src.dashboard import _ReplayState, make_handler
from src.pipeline.consumer import (
    _predict_with_reasons,
    _score_batch_rows,
    load_and_validate_model,
    run_consumer,
    score_raw_message,
)
from src.pipeline.inspect_output import DRIFT_FEATURES, compute_drift_report, compute_psi, inspect_outputs
from src.pipeline.producer import connect_redis, replay_stream
from src.ui_data import build_dashboard_payload


class _FakeRedis:
    """In-memory subset of Redis Streams API for deterministic pipeline tests."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.groups: dict[tuple[str, str], tuple[int, int]] = {}
        self.pending: dict[tuple[str, str, str], list[tuple[str, dict[str, str]]]] = {}
        self.acked: dict[tuple[str, str], list[str]] = {}
        self._seq = 0
        self.read_calls = 0

    def ping(self) -> bool:
        return True

    def xlen(self, name: str) -> int:
        return len(self.streams.get(name, []))

    def xadd(self, name: str, fields: dict[str, Any], maxlen: int | None = None, approximate: bool = True) -> str:
        self._seq += 1
        msg_id = f"{self._seq}-0"
        str_fields = {str(k): str(v) for k, v in fields.items()}
        buf = self.streams.setdefault(name, [])
        buf.append((msg_id, str_fields))
        if maxlen is not None and len(buf) > maxlen:
            del buf[: len(buf) - maxlen]
        return msg_id

    def xgroup_create(self, name: str, groupname: str, id: str = "0", mkstream: bool = False) -> None:
        if mkstream and name not in self.streams:
            self.streams[name] = []
        key = (name, groupname)
        if key in self.groups:
            raise redis.exceptions.ResponseError("BUSYGROUP Consumer Group name already exists")
        items = self.streams.get(name, [])
        if id == "0":
            self.groups[key] = (0, 0)
        else:
            self.groups[key] = self._id_tuple(items[-1][0]) if items else (0, 0)

    def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict[str, str],
        count: int = 10,
        block: int = 0,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        self.read_calls += 1
        out = []
        for stream_name, cursor in streams.items():
            key = (stream_name, groupname)
            pel_key = (stream_name, groupname, consumername)
            if cursor == "0":
                out.append((stream_name, list(self.pending.get(pel_key, [])[:count])))
                continue
            assert cursor == ">"
            last_id = self.groups[key]
            items = self.streams.get(stream_name, [])
            unread = [(mid, fields) for mid, fields in items if self._id_tuple(mid) > last_id]
            if unread:
                batch = unread[:count]
                self.groups[key] = self._id_tuple(batch[-1][0])
                self.pending.setdefault(pel_key, []).extend(batch)
                out.append((stream_name, batch))
        return out

    def xack(self, name: str, groupname: str, *ids: str) -> int:
        bucket = self.acked.setdefault((name, groupname), [])
        bucket.extend(ids)
        id_set = set(ids)
        for (s_name, g_name, _c), pel in list(self.pending.items()):
            if s_name == name and g_name == groupname:
                self.pending[(s_name, g_name, _c)] = [(mid, f) for mid, f in pel if mid not in id_set]
        return len(ids)

    @staticmethod
    def _id_tuple(msg_id: str) -> tuple[int, int]:
        parts = msg_id.split("-", 1)
        return int(parts[0]), int(parts[1]) if len(parts) > 1 else 0

    def xpending(self, name: str, groupname: str) -> dict[str, Any]:
        all_pel = [
            entry
            for (s_name, g_name, _c), pel in self.pending.items()
            if s_name == name and g_name == groupname
            for entry in pel
        ]
        if not all_pel:
            return {"pending": 0, "min": None, "max": None, "consumers": []}
        ordered = sorted((mid for mid, _ in all_pel), key=self._id_tuple)
        return {"pending": len(ordered), "min": ordered[0], "max": ordered[-1], "consumers": []}

    def xrange(
        self,
        name: str,
        min: str = "-",
        max: str = "+",
        count: int | None = None,
    ) -> list[tuple[str, dict[str, str]]]:
        items = self.streams.get(name, [])
        exclusive_max = max.startswith("(")
        max_bound = max[1:] if exclusive_max else max
        res: list[tuple[str, dict[str, str]]] = []
        for mid, fields in items:
            if min != "-" and self._id_tuple(mid) < self._id_tuple(min):
                continue
            if max != "+":
                cmp = self._id_tuple(mid)
                lim = self._id_tuple(max_bound)
                if cmp >= lim if exclusive_max else cmp > lim:
                    continue
            res.append((mid, fields))
            if count is not None and len(res) >= count:
                break
        return res

    def xdel(self, name: str, *ids: str) -> int:
        id_set = set(ids)
        items = self.streams.get(name, [])
        kept = [(mid, fields) for mid, fields in items if mid not in id_set]
        deleted = len(items) - len(kept)
        self.streams[name] = kept
        return deleted


def _make_cfg(tmp_path: Path, stream_csv: Path, model_path: Path, meta_path: Path) -> Config:
    return Config(
        train_data_path=Path("data/sessions_train.csv"),
        stream_data_path=stream_csv,
        model_path=model_path,
        model_meta_path=meta_path,
        output_scored_path=tmp_path / "scored_sessions.csv",
        output_dlq_path=tmp_path / "dead_letter.jsonl",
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


def test_load_config_reads_env_dynamically(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("REDIS_HOST", "redis-custom")
    monkeypatch.setenv("REDIS_PORT", "6380")
    monkeypatch.setenv("DRAIN_AND_EXIT", "false")
    monkeypatch.setenv("OUTPUT_SCORED_PATH", str(tmp_path / "out.csv"))
    monkeypatch.setenv("CONSUMER_NAME", "")

    cfg = load_config()
    assert cfg.redis_host == "redis-custom"
    assert cfg.redis_port == 6380
    assert cfg.drain_and_exit is False
    assert cfg.output_scored_path == tmp_path / "out.csv"
    assert cfg.consumer_name == socket.gethostname()

    monkeypatch.setenv("CONSUMER_NAME", "scorer-custom")
    assert load_config().consumer_name == "scorer-custom"


def test_fail_fast_when_model_cannot_load(tmp_path: Path):
    fake = _FakeRedis()
    fake.xadd("sessions:raw", {"session_id": "s_1", "payload": "{}"})

    missing_cfg = _make_cfg(
        tmp_path,
        Path("data/stream_sessions.csv"),
        tmp_path / "does_not_exist.joblib",
        tmp_path / "missing_meta.json",
    )
    with pytest.raises(RuntimeError, match="Model artifact not found"):
        run_consumer(missing_cfg, redis_client=fake)
    assert fake.read_calls == 0  # never consumed or ACKed messages

    corrupt_model = tmp_path / "corrupt.joblib"
    corrupt_model.write_bytes(b"not-a-valid-joblib-file")
    corrupt_cfg = _make_cfg(tmp_path, Path("data/stream_sessions.csv"), corrupt_model, tmp_path / "no_meta.json")
    with pytest.raises(RuntimeError, match="Failed to load model"):
        run_consumer(corrupt_cfg, redis_client=fake)
    assert fake.read_calls == 0

    bad_meta = tmp_path / "bad_meta.json"
    bad_meta.write_text(json.dumps({"model_version": "bad", "feature_columns": ["wrong_col"]}), encoding="utf-8")
    with pytest.raises(RuntimeError, match="Feature schema mismatch"):
        load_and_validate_model(Path("artifacts/model.joblib"), bad_meta)


def test_malformed_records_and_corrupt_envelope_quarantined_to_dlq(tmp_path: Path):
    # Take 2 valid rows and craft 4 failure variants
    src_df = pd.read_csv("data/stream_sessions.csv").head(20)
    clean_rows = src_df[~src_df["session_id"].isin({"h_001175", "h_003290"})].head(2).to_dict(orient="records")

    bad_ts = dict(clean_rows[0], session_id="bad_ts", event_ts="")
    bad_json = dict(clean_rows[0], session_id="bad_json", sensor_payload='{"accel":{"mean":0.1,')
    bad_retry = dict(clean_rows[0], session_id="bad_retry", retry_count="-")
    bad_hs = dict(clean_rows[0], session_id="bad_hs", handshake_ms="")

    csv_path = tmp_path / "mini_stream.csv"
    all_rows = [clean_rows[0], bad_ts, bad_json, bad_retry, bad_hs, clean_rows[1]]
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(src_df.columns))
        writer.writeheader()
        writer.writerows(all_rows)

    fake = _FakeRedis()
    cfg = _make_cfg(tmp_path, csv_path, Path("artifacts/model.joblib"), Path("artifacts/model_meta.json"))
    assert replay_stream(cfg, redis_client=fake) == 6
    # Inject a corrupt stream envelope directly to verify envelope resilience
    fake.xadd("sessions:raw", {"session_id": "bad_env", "payload": "{corrupt"})

    summary = run_consumer(cfg, redis_client=fake)
    assert summary == {"scored": 2, "dlq": 5, "total": 7}
    assert len(fake.acked[("sessions:raw", "scorer-group")]) == 7
    assert len(fake.streams["sessions:dlq"]) == 5

    scored_df = pd.read_csv(cfg.output_scored_path)
    assert len(scored_df) == 2
    assert ((scored_df["risk_score"] >= 0.0) & (scored_df["risk_score"] <= 1.0)).all()

    dlq_entries = [json.loads(line) for line in cfg.output_dlq_path.read_text(encoding="utf-8").splitlines()]
    assert [e["session_id"] for e in dlq_entries] == ["bad_ts", "bad_json", "bad_retry", "bad_hs", "bad_env"]
    assert [e["error_category"] for e in dlq_entries] == [
        "missing_required_field",
        "invalid_json_payload",
        "invalid_numeric_format",
        "missing_required_field",
        "invalid_stream_envelope",
    ]
    assert [e["field"] for e in dlq_entries] == [
        "event_ts",
        "sensor_payload",
        "retry_count",
        "handshake_ms",
        "payload",
    ]


def test_full_stream_replay_end_to_end_with_fake_redis(tmp_path: Path):
    fake = _FakeRedis()
    cfg = _make_cfg(
        tmp_path,
        Path("data/stream_sessions.csv"),
        Path("artifacts/model.joblib"),
        Path("artifacts/model_meta.json"),
    )
    published = replay_stream(cfg, redis_client=fake)
    assert published == 4430

    summary = run_consumer(cfg, redis_client=fake)
    assert summary == {"scored": 4422, "dlq": 8, "total": 4430}

    scored_df = pd.read_csv(cfg.output_scored_path)
    assert len(scored_df) == 4422
    assert scored_df["session_id"].nunique() == 4422
    assert scored_df["risk_score"].notna().all()
    assert ((scored_df["risk_score"] >= 0.0) & (scored_df["risk_score"] <= 1.0)).all()
    high_risk = scored_df[scored_df["risk_score"] >= 0.5]
    assert len(high_risk) > 0 and high_risk["top_reasons"].fillna("").str.contains(r":\+").all()

    dlq_entries = [json.loads(line) for line in cfg.output_dlq_path.read_text(encoding="utf-8").splitlines()]
    assert len(dlq_entries) == 8
    assert {e["session_id"] for e in dlq_entries} == {
        "h_001175",
        "h_003290",
        "h_002317",
        "h_001300",
        "h_000748",
        "h_000386",
        "h_003196",
        "h_004034",
    }

    # Verify score_raw_message directly with loaded model
    model = joblib.load("artifacts/model.joblib")
    scored, dlq = score_raw_message({"session_id": "x"}, model, "logreg-v1")
    assert scored is None and dlq is not None and dlq["error_category"] == "invalid_stream_envelope"


def test_dashboard_payload_system_load_and_grouped_dlq(tmp_path: Path):
    fake = _FakeRedis()
    cfg = _make_cfg(
        tmp_path,
        Path("data/stream_sessions.csv"),
        Path("artifacts/model.joblib"),
        Path("artifacts/model_meta.json"),
    )
    replay_stream(cfg, redis_client=fake)
    run_consumer(cfg, redis_client=fake)

    payload = build_dashboard_payload(cfg, redis_client=fake)
    assert payload["redis"]["connected"] is True
    assert "cpu_count" in payload["system"]
    assert payload["scored"]["total"] == 4422
    assert payload["dlq"]["total"] == 8
    assert payload["dlq"]["by_category"] == {
        "missing_required_field": 2,
        "invalid_json_payload": 2,
        "invalid_numeric_format": 4,
    }
    assert payload["dlq"]["fields_by_category"]["invalid_numeric_format"] == {
        "handshake_ms": 2,
        "retry_count": 2,
    }
    assert len(payload["scored"]["histogram"]) == 10
    assert len(payload["scored"]["top_accounts"]) == 10

    # Verify live HTTP dashboard serves GET / and GET /api/data with job history
    from http.server import ThreadingHTTPServer
    import threading
    import urllib.request

    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cfg, _ReplayState()))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/") as resp:
            assert resp.status == 200
            html_bytes = resp.read()
            assert b"LIVE DASHBOARD" in html_bytes
            assert b"System Load" in html_bytes
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/data") as resp:
            assert resp.status == 200
            body = json.loads(resp.read().decode("utf-8"))
            assert body["scored"]["total"] == 4422
            assert body["dlq"]["total"] == 8
            assert len(body["job"]["history"]) == 1
    finally:
        server.shutdown()
        server.server_close()


def test_batch_inference_fallback_isolates_single_bad_row():
    class _NanOnSecondModel:
        def predict_proba(self, df: pd.DataFrame) -> np.ndarray:
            out = []
            for row_i in range(len(df)):
                p = float("nan") if df.iloc[row_i]["handshake_ms"] == 999.0 else 0.25
                out.append([1.0 - p, p])
            return np.asarray(out, dtype=float)

    prepared = [
        ({"session_id": "s_ok_1", "account_id": "a1", "event_ts": "2026-09-01T00:00:00Z"}, {"handshake_ms": 10.0}, "2026-09-01T00:00:00+00:00"),
        ({"session_id": "s_bad", "account_id": "a1", "event_ts": "2026-09-01T00:01:00Z"}, {"handshake_ms": 999.0}, "2026-09-01T00:01:00+00:00"),
        ({"session_id": "s_ok_2", "account_id": "a1", "event_ts": "2026-09-01T00:02:00Z"}, {"handshake_ms": 20.0}, "2026-09-01T00:02:00+00:00"),
    ]
    scored, dlq = _score_batch_rows(prepared, _NanOnSecondModel(), "stub-v1")
    assert [r["session_id"] for r in scored] == ["s_ok_1", "s_ok_2"]
    assert all(r["top_reasons"] == "" for r in scored)
    assert len(dlq) == 1 and dlq[0]["session_id"] == "s_bad" and dlq[0]["error_category"] == "inference_error"


def test_predict_with_reasons_matches_pipeline_proba_and_log_odds_drivers():
    from src.features import ALL_FEATURE_COLS, extract_session_features

    model = joblib.load("artifacts/model.joblib")
    raw_df = pd.read_csv("data/stream_sessions.csv")
    sample = raw_df[raw_df["session_id"].isin({"h_002008", "h_003180", "h_000001"})].to_dict(orient="records")
    feat_df = pd.DataFrame([extract_session_features(r) for r in sample], columns=list(ALL_FEATURE_COLS))

    probs, reasons = _predict_with_reasons(model, feat_df, top_k=3)
    expected_probs = model.predict_proba(feat_df)[:, 1]
    assert np.allclose(probs, expected_probs, atol=1e-12)

    for row_idx, reason_str in enumerate(reasons):
        if probs[row_idx] >= 0.5:
            parts = reason_str.split(";")
            assert 1 <= len(parts) <= 3
            vals = [float(p.split(":+")[1]) for p in parts]
            assert vals == sorted(vals, reverse=True)
            assert all(v > 0.0 for v in vals)


def test_startup_timeout_connect_failure_and_replay_throttle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    fake = _FakeRedis()
    cfg = replace(
        _make_cfg(tmp_path, Path("data/stream_sessions.csv"), Path("artifacts/model.joblib"), Path("artifacts/model_meta.json")),
        startup_timeout_s=0.02,
        poll_block_ms=1,
    )
    with pytest.raises(RuntimeError, match="startup timeout"):
        run_consumer(cfg, redis_client=fake)

    class _DownRedis:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def ping(self) -> bool:
            raise redis.ConnectionError("connection refused")

    monkeypatch.setattr("src.pipeline.producer.redis.Redis", _DownRedis)
    with pytest.raises(RuntimeError, match="Failed to connect to Redis"):
        connect_redis(cfg, retries=2, retry_delay=0.0)

    src_df = pd.read_csv("data/stream_sessions.csv").head(3)
    mini_csv = tmp_path / "mini.csv"
    src_df.to_csv(mini_csv, index=False)
    sleeps: list[float] = []
    monkeypatch.setattr("src.pipeline.producer.time.sleep", sleeps.append)
    throttled_cfg = replace(cfg, stream_data_path=mini_csv, replay_rate_rps=10.0)
    assert replay_stream(throttled_cfg, redis_client=fake) == 3
    assert len(sleeps) == 3 and all(s == pytest.approx(0.1) for s in sleeps)


def test_slow_replay_waits_and_backlog_not_dropped_above_stream_maxlen(tmp_path: Path):
    src_df = pd.read_csv("data/stream_sessions.csv")
    clean_rows = src_df[~src_df["session_id"].isin({"h_001175", "h_003290", "h_002317", "h_001300", "h_000748", "h_000386", "h_003196", "h_004034"})]

    # 1. Slow replay (REPLAY_RATE_RPS=5 => min_idle_s=0.4s) does not exit after 2 empty 1ms polls
    fake_slow = _FakeRedis()
    two_csv = tmp_path / "two.csv"
    clean_rows.head(2).to_csv(two_csv, index=False)
    rows = [clean_rows.iloc[i].to_dict() for i in range(2)]
    fake_slow.xadd("sessions:raw", {"session_id": rows[0]["session_id"], "payload": json.dumps(rows[0])})

    def _delayed_second() -> None:
        time.sleep(0.05)
        fake_slow.xadd("sessions:raw", {"session_id": rows[1]["session_id"], "payload": json.dumps(rows[1])})

    t = threading.Thread(target=_delayed_second, daemon=True)
    t.start()
    slow_cfg = replace(
        _make_cfg(tmp_path / "slow", two_csv, Path("artifacts/model.joblib"), Path("artifacts/model_meta.json")),
        replay_rate_rps=5.0,
        poll_block_ms=1,
        idle_exit_polls=2,
    )
    assert run_consumer(slow_cfg, redis_client=fake_slow) == {"scored": 2, "dlq": 0, "total": 2}
    t.join(timeout=1.0)

    # 2. Backlog > STREAM_MAXLEN delivers all 12 unread rows before post-ACK trimming to 5
    fake_trim = _FakeRedis()
    twelve_csv = tmp_path / "twelve.csv"
    clean_rows.head(12).to_csv(twelve_csv, index=False)
    trim_cfg = replace(
        _make_cfg(tmp_path / "trim", twelve_csv, Path("artifacts/model.joblib"), Path("artifacts/model_meta.json")),
        stream_maxlen=5,
        batch_size=4,
    )
    assert replay_stream(trim_cfg, redis_client=fake_trim) == 12
    assert fake_trim.xlen("sessions:raw") == 12
    assert run_consumer(trim_cfg, redis_client=fake_trim) == {"scored": 12, "dlq": 0, "total": 12}
    assert fake_trim.xlen("sessions:raw") == 5


def test_pel_recovery_reconnect_and_concurrent_workers_with_inspect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    src_df = pd.read_csv("data/stream_sessions.csv")
    clean_rows = src_df[~src_df["session_id"].isin({"h_001175", "h_003290", "h_002317", "h_001300", "h_000748", "h_000386", "h_003196", "h_004034"})]

    # 1. Recover pre-existing PEL entry ("0") and survive transient ConnectionError on ">"
    fake = _FakeRedis()
    fake.xgroup_create("sessions:raw", "scorer-group", id="0", mkstream=True)
    r0, r1 = clean_rows.iloc[0].to_dict(), clean_rows.iloc[1].to_dict()
    fake.pending[("sessions:raw", "scorer-group", "scorer-test")] = [
        ("1-0", {"session_id": r0["session_id"], "payload": json.dumps(r0)}),
    ]
    fake.xadd("sessions:raw", {"session_id": r1["session_id"], "payload": json.dumps(r1)})

    orig_xread = fake.xreadgroup
    failed_once = False

    def _flaky_xreadgroup(groupname: str, consumername: str, streams: dict[str, str], count: int = 10, block: int = 0):
        nonlocal failed_once
        if streams.get("sessions:raw") == ">" and not failed_once:
            failed_once = True
            raise redis.ConnectionError("transient blip")
        return orig_xread(groupname, consumername, streams, count=count, block=block)

    monkeypatch.setattr(fake, "xreadgroup", _flaky_xreadgroup)
    monkeypatch.setattr("src.pipeline.consumer.connect_redis", lambda _cfg: fake)

    pel_cfg = _make_cfg(tmp_path / "pel", Path("data/stream_sessions.csv"), Path("artifacts/model.joblib"), Path("artifacts/model_meta.json"))
    assert run_consumer(pel_cfg, redis_client=fake) == {"scored": 2, "dlq": 0, "total": 2}
    assert fake.xpending("sessions:raw", "scorer-group")["pending"] == 0

    # 1b. Idempotent crash recovery: if SIGKILL hit after file flush and before XACK, PEL redelivery writes zero duplicates
    fake.pending[("sessions:raw", "scorer-group", "scorer-test")] = [
        ("1-0", {"session_id": r0["session_id"], "payload": json.dumps(r0)}),
    ]
    assert run_consumer(pel_cfg, redis_client=fake) == {"scored": 0, "dlq": 0, "total": 0}
    assert fake.xpending("sessions:raw", "scorer-group")["pending"] == 0
    recovered_df = pd.read_csv(pel_cfg.output_scored_path)
    assert len(recovered_df) == 2 and recovered_df["session_id"].nunique() == 2

    # 2. Concurrent scaled workers write 1 clean CSV header and inspect_outputs succeeds
    shared_fake = _FakeRedis()
    batch_csv = tmp_path / "batch20.csv"
    clean_rows.head(20).to_csv(batch_csv, index=False)
    base_cfg = replace(
        _make_cfg(tmp_path / "scaled", batch_csv, Path("artifacts/model.joblib"), Path("artifacts/model_meta.json")),
        batch_size=4,
    )
    assert replay_stream(base_cfg, redis_client=shared_fake) == 20

    lock = threading.Lock()
    start_barrier = threading.Barrier(2)
    started_consumers: set[str] = set()
    orig_read = shared_fake.xreadgroup
    orig_ack = shared_fake.xack

    def _sync_read(groupname: str, consumername: str, streams: dict[str, str], **kwargs: Any):
        if streams.get("sessions:raw") == ">" and consumername not in started_consumers:
            started_consumers.add(consumername)
            start_barrier.wait(timeout=5.0)
        with lock:
            return orig_read(groupname, consumername, streams, **kwargs)

    def _sync_ack(*args: Any, **kwargs: Any):
        with lock:
            return orig_ack(*args, **kwargs)

    monkeypatch.setattr(shared_fake, "xreadgroup", _sync_read)
    monkeypatch.setattr(shared_fake, "xack", _sync_ack)

    c1 = replace(base_cfg, consumer_name="scorer-1")
    c2 = replace(base_cfg, consumer_name="scorer-2")
    with ThreadPoolExecutor(max_workers=2) as pool:
        res = list(pool.map(lambda c: run_consumer(c, redis_client=shared_fake), [c1, c2]))

    assert sum(r["scored"] for r in res) == 20
    lines = base_cfg.output_scored_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 21
    assert sum(1 for line in lines if line.startswith("session_id,")) == 1

    inspect_outputs(base_cfg)
    out_text = capsys.readouterr().out
    assert "Total rows : 20" in out_text
    assert "Feature Drift (Train vs Stream PSI)" in out_text


def test_compute_psi_and_train_stream_drift_report():
    rng = np.random.default_rng(42)
    base = rng.normal(loc=0.0, scale=1.0, size=5000)
    same = rng.normal(loc=0.0, scale=1.0, size=5000)
    shifted = rng.normal(loc=1.5, scale=1.0, size=5000)

    assert compute_psi(base, same) < 0.05
    assert compute_psi(base, shifted) >= 0.25
    # Handles heavily tied discrete values (e.g., retry_count mostly 0)
    zeros = np.array([0.0] * 800 + [1.0] * 150 + [2.0] * 50)
    assert compute_psi(zeros, zeros) == pytest.approx(0.0, abs=1e-9)

    report = compute_drift_report(Path("data/sessions_train.csv"), Path("data/stream_sessions.csv"))
    assert [r["feature"] for r in report] == list(DRIFT_FEATURES)
    assert all(np.isfinite(r["psi"]) and r["psi"] >= 0.0 for r in report)


def test_consumer_logs_active_throughput_e2e_latency_and_pipelines_dlq(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    fake = _FakeRedis()
    pipe_execs = 0

    class _FakePipeline:
        def __init__(self, target: _FakeRedis) -> None:
            self._target = target
            self._ops: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

        def xadd(self, *args: Any, **kwargs: Any) -> "_FakePipeline":
            self._ops.append((args, kwargs))
            return self

        def execute(self) -> list[str]:
            nonlocal pipe_execs
            pipe_execs += 1
            return [self._target.xadd(*args, **kwargs) for args, kwargs in self._ops]

    fake.pipeline = lambda transaction=False: _FakePipeline(fake)  # type: ignore[attr-defined]
    fake.xadd("sessions:raw", {"session_id": "bad_1", "payload": "{bad", "ingested_at": "2026-09-01T00:00:00Z"})

    cfg = _make_cfg(
        tmp_path,
        Path("data/stream_sessions.csv"),
        Path("artifacts/model.joblib"),
        Path("artifacts/model_meta.json"),
    )
    with caplog.at_level("INFO", logger="scorer"):
        res = run_consumer(cfg, redis_client=fake)

    assert res == {"scored": 0, "dlq": 1, "total": 1}
    assert pipe_execs == 1
    assert any("active_throughput=" in rec.message and "e2e_ms(p50=" in rec.message for rec in caplog.records)


def test_dashboard_csv_summary_caches_unchanged_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    csv_path = tmp_path / "scored.csv"
    pd.DataFrame([{
        "session_id": "s1",
        "account_id": "a1",
        "event_ts": "2026-09-01T00:00:00Z",
        "risk_score": 0.9,
        "model_version": "logreg-v1",
        "scored_at": "2026-09-01T00:00:01Z",
    }]).to_csv(csv_path, index=False)

    cfg = _make_cfg(tmp_path, Path("data/stream_sessions.csv"), Path("artifacts/model.joblib"), Path("artifacts/model_meta.json"))
    cfg = replace(cfg, output_scored_path=csv_path)

    reads = 0
    orig_read_csv = pd.read_csv

    def _counting_read_csv(*args: Any, **kwargs: Any) -> pd.DataFrame:
        nonlocal reads
        reads += 1
        return orig_read_csv(*args, **kwargs)

    monkeypatch.setattr("src.ui_data.pd.read_csv", _counting_read_csv)
    first = build_dashboard_payload(cfg, redis_client=_FakeRedis())
    second = build_dashboard_payload(cfg, redis_client=_FakeRedis())
    assert first["scored"]["total"] == 1 and second["scored"]["total"] == 1
    assert reads == 1
