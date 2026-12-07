"""Unit and integration tests for Redis Streams producer, scorer consumer, and failure modes."""

from __future__ import annotations

import csv
import json
from pathlib import Path
import socket
from typing import Any

import joblib
import pandas as pd
import pytest
import redis

from src.config import Config, load_config
from src.dashboard import _ReplayState, make_handler
from src.pipeline.consumer import load_and_validate_model, run_consumer, score_raw_message
from src.pipeline.producer import replay_stream
from src.ui_data import build_dashboard_payload


class _FakeRedis:
    """In-memory subset of Redis Streams API for deterministic pipeline tests."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.groups: dict[tuple[str, str], int] = {}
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
        self.groups[key] = 0 if id == "0" else len(self.streams.get(name, []))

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
            idx = self.groups[key]
            items = self.streams.get(stream_name, [])
            if idx < len(items):
                batch = items[idx : idx + count]
                self.groups[key] = idx + len(batch)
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
