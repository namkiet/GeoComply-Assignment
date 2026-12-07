"""Replay stream_sessions.csv in order into a Redis Stream."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any

import redis

from src.config import Config, load_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("producer")


def connect_redis(cfg: Config, retries: int = 20, retry_delay: float = 0.5) -> redis.Redis:
    """Connect to Redis with startup retries until broker is ready."""
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            client = redis.Redis(
                host=cfg.redis_host,
                port=cfg.redis_port,
                db=cfg.redis_db,
                decode_responses=True,
            )
            client.ping()
            return client
        except redis.RedisError as exc:
            last_err = exc
            logger.info("Waiting for Redis (%s:%s), attempt %d/%d...", cfg.redis_host, cfg.redis_port, attempt, retries)
            time.sleep(retry_delay)
    raise RuntimeError(f"Failed to connect to Redis at {cfg.redis_host}:{cfg.redis_port}") from last_err


def _warn_if_backlog(client: Any, cfg: Config, warned: bool) -> bool:
    if warned or cfg.stream_maxlen <= 0 or not hasattr(client, "xlen"):
        return warned
    cur_len = int(client.xlen(cfg.stream_key))
    if cur_len > cfg.stream_maxlen:
        logger.warning(
            "Stream '%s' backlog (%d) exceeded STREAM_MAXLEN (%d); consumer is lagging",
            cfg.stream_key,
            cur_len,
            cfg.stream_maxlen,
        )
        return True
    return False


def replay_stream(cfg: Config | None = None, redis_client: Any = None) -> int:
    """Publish every row of stream_sessions.csv as JSON payload into Redis Stream."""
    cfg = cfg or load_config()
    if not cfg.stream_data_path.exists():
        raise FileNotFoundError(f"Stream dataset not found: {cfg.stream_data_path}")

    client = redis_client if redis_client is not None else connect_redis(cfg)
    sleep_s = (1.0 / cfg.replay_rate_rps) if cfg.replay_rate_rps > 0 else 0.0

    published = 0
    warned_backlog = False
    t0 = time.perf_counter()
    with cfg.stream_data_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            clean_row = {k: ("" if v is None else v) for k, v in row.items() if k is not None}
            msg = {
                "session_id": str(clean_row.get("session_id", "")),
                "payload": json.dumps(clean_row, ensure_ascii=False),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
            client.xadd(cfg.stream_key, msg)
            published += 1
            if published % 1000 == 0:
                logger.info("Published %d sessions to stream '%s'", published, cfg.stream_key)
                warned_backlog = _warn_if_backlog(client, cfg, warned_backlog)
            if sleep_s > 0:
                time.sleep(sleep_s)

    _warn_if_backlog(client, cfg, warned_backlog)

    elapsed = time.perf_counter() - t0
    logger.info("Replay complete: published %d sessions to '%s' in %.2fs", published, cfg.stream_key, elapsed)
    return published


def main() -> None:
    replay_stream()


if __name__ == "__main__":
    main()
