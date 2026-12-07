"""Lightweight local web dashboard for live Redis Stream inspection, replay, and system load."""

from __future__ import annotations

from collections import deque
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
import threading
import time
from typing import Any

from src.config import Config, load_config
from src.pipeline.consumer import run_consumer
from src.pipeline.producer import connect_redis, replay_stream
from src.ui_data import build_dashboard_payload, render_dashboard_html


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("dashboard")


class _ReplayState:
    def __init__(self, max_history: int = 40) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.phase = "idle"
        self.progress: dict[str, Any] = {}
        self.last_result: dict[str, Any] | None = None
        self.last_error: str | None = None
        self.history: deque[dict[str, Any]] = deque(maxlen=max_history)

    def record_sample(self, payload: dict[str, Any]) -> None:
        with self.lock:
            tp = 0.0
            if self.running:
                tp = float(self.progress.get("throughput_msg_s") or 0.0)
            elif self.last_result is not None:
                tp = float(self.last_result.get("throughput_msg_s") or 0.0)
            rd = payload.get("redis", {})
            sys_m = payload.get("system", {})
            self.history.append({
                "t": payload.get("generated_at"),
                "throughput_msg_s": tp,
                "raw_len": rd.get("raw_stream_len"),
                "pending": rd.get("pending") or 0,
                "lag": rd.get("lag") or 0,
                "rss_mb": sys_m.get("process_rss_mb"),
                "redis_mem_mb": rd.get("used_memory_mb"),
                "ops_per_sec": rd.get("ops_per_sec"),
            })

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "running": self.running,
                "phase": self.phase,
                "progress": dict(self.progress),
                "last_result": self.last_result,
                "last_error": self.last_error,
                "history": list(self.history),
            }


def _run_replay_job(cfg: Config, state: _ReplayState) -> None:
    t0 = time.monotonic()
    try:
        for path in (cfg.output_scored_path, cfg.output_dlq_path):
            if path.exists():
                path.unlink()

        client = connect_redis(cfg, retries=3, retry_delay=0.3)
        client.delete(cfg.stream_key, cfg.dlq_stream_key)

        with state.lock:
            state.phase = "publishing"
            state.progress = {}

        t_pub = time.monotonic()
        published = replay_stream(cfg, redis_client=client)
        publish_s = round(time.monotonic() - t_pub, 2)

        with state.lock:
            state.phase = "scoring"

        def _on_batch(stats: dict[str, Any]) -> None:
            with state.lock:
                state.progress = stats

        ui_cfg = replace(cfg, drain_and_exit=True, poll_block_ms=200, idle_exit_polls=2)
        summary = run_consumer(ui_cfg, redis_client=client, on_batch=_on_batch)
        total_s = max(time.monotonic() - t0, 1e-6)
        throughput = round(summary["total"] / total_s, 1)

        with state.lock:
            avg_msg_ms = state.progress.get("avg_msg_ms")
            state.last_result = {
                "published": published,
                **summary,
                "publish_s": publish_s,
                "total_s": round(total_s, 2),
                "throughput_msg_s": throughput,
                "avg_msg_ms": avg_msg_ms,
            }
            state.last_error = None
    except Exception as exc:
        logger.exception("Dashboard replay failed")
        with state.lock:
            state.last_error = str(exc)
    finally:
        with state.lock:
            state.running = False
            state.phase = "idle"


def make_handler(cfg: Config, state: _ReplayState) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/":
                payload = build_dashboard_payload(cfg)
                payload["job"] = state.snapshot()
                html_bytes = render_dashboard_html(payload).encode("utf-8")
                self._send(200, "text/html; charset=utf-8", html_bytes)
            elif self.path == "/api/data":
                payload = build_dashboard_payload(cfg)
                state.record_sample(payload)
                payload["job"] = state.snapshot()
                self._send(200, "application/json; charset=utf-8", json.dumps(payload).encode("utf-8"))
            else:
                self._send(404, "text/plain; charset=utf-8", b"Not Found")

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/api/replay":
                self._send(404, "application/json; charset=utf-8", b'{"error":"Not Found"}')
                return

            try:
                connect_redis(cfg, retries=1, retry_delay=0.1)
            except Exception:
                msg = (
                    f"Redis not reachable at {cfg.redis_host}:{cfg.redis_port}. "
                    "Start Redis first (e.g., make ui or docker compose up -d redis)."
                )
                self._send(503, "application/json; charset=utf-8", json.dumps({"error": msg}).encode("utf-8"))
                return

            with state.lock:
                if state.running:
                    self._send(409, "application/json; charset=utf-8", b'{"error":"Replay already running"}')
                    return
                state.running = True
                state.phase = "starting"
                state.last_error = None

            threading.Thread(target=_run_replay_job, args=(cfg, state), daemon=True).start()
            self._send(202, "application/json; charset=utf-8", b'{"status":"started"}')

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            logger.debug("HTTP %s", format % args)

    return Handler


def main() -> None:
    cfg = load_config()
    host = os.getenv("UI_HOST", "127.0.0.1")
    port = int(os.getenv("UI_PORT", "8501"))
    state = _ReplayState()
    server = ThreadingHTTPServer((host, port), make_handler(cfg, state))
    logger.info("Dashboard listening on http://%s:%d (Ctrl+C to stop)", host, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down dashboard...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
