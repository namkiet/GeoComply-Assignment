"""Environment-driven configuration with relative project defaults."""

from dataclasses import dataclass
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_path(env_key: str, default_rel: str) -> Path:
    raw = os.getenv(env_key, default_rel)
    path = Path(raw)
    return path if path.is_absolute() else PROJECT_ROOT / path


def _get_bool(env_key: str, default: bool) -> bool:
    raw = os.getenv(env_key)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Config:
    train_data_path: Path = _resolve_path("TRAIN_DATA_PATH", "data/sessions_train.csv")
    stream_data_path: Path = _resolve_path("STREAM_DATA_PATH", "data/stream_sessions.csv")
    model_path: Path = _resolve_path("MODEL_PATH", "artifacts/model.joblib")
    model_meta_path: Path = _resolve_path("MODEL_META_PATH", "artifacts/model_meta.json")
    output_scored_path: Path = _resolve_path("OUTPUT_SCORED_PATH", "output/scored_sessions.csv")
    output_dlq_path: Path = _resolve_path("OUTPUT_DLQ_PATH", "output/dead_letter.jsonl")

    redis_host: str = os.getenv("REDIS_HOST", "localhost")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))
    redis_db: int = int(os.getenv("REDIS_DB", "0"))
    stream_key: str = os.getenv("STREAM_KEY", "sessions:raw")
    dlq_stream_key: str = os.getenv("DLQ_STREAM_KEY", "sessions:dlq")
    consumer_group: str = os.getenv("CONSUMER_GROUP", "scorer-group")
    consumer_name: str = os.getenv("CONSUMER_NAME", "scorer-1")
    stream_maxlen: int = int(os.getenv("STREAM_MAXLEN", "10000"))

    replay_rate_rps: float = float(os.getenv("REPLAY_RATE_RPS", "0"))
    drain_and_exit: bool = _get_bool("DRAIN_AND_EXIT", True)
    poll_block_ms: int = int(os.getenv("POLL_BLOCK_MS", "1000"))
    idle_exit_polls: int = int(os.getenv("IDLE_EXIT_POLLS", "3"))


def load_config() -> Config:
    return Config()
