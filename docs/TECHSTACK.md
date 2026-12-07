# Tech Stack

This document records the technology choices for the session risk scoring project and the rationale behind them.

## Core Runtime & Packaging
- **Python 3.11**: Pinned runtime across development, training, and serving containers for consistent dependency resolution and wheel availability.
- **Docker & Docker Compose**: Ensures the full pipeline runs identically on any reviewer's machine without local Python or service-installation drift.
- **Makefile**: Single-entry CLI wrapper for building, running, inspecting outputs, retraining, and testing.

## Data Processing & Modeling
- **pandas & numpy**: Tabular data loading, timestamp parsing, and numeric feature transformations.
- **scikit-learn & joblib**: Pure `scikit-learn` modeling and preprocessing pipelines serialized with `joblib`. Avoids native C++/OpenMP runtime friction across architectures (x86_64 / ARM64) while keeping startup and per-session inference fast.

## Streaming Pipeline
- **Redis 7 (Redis Streams)**: Lightweight message broker (~35MB image, sub-second startup) providing:
  - Append-only log (`XADD`) with bounded memory (`MAXLEN`).
  - Consumer groups (`XREADGROUP`) with explicit acknowledgments (`XACK`) for at-least-once delivery and horizontal worker scaling.
  - Dead-letter stream (`sessions:dlq`) + local JSONL sink for quarantining malformed records without blocking consumption.
- **redis-py**: Official Python client for Redis Streams.

## Configuration & Testing
- **Environment variables (`src/config.py` + `.env.example`)**: All file paths, broker hosts/ports, stream names, and replay settings are configurable with sensible relative defaults.
- **pytest**: Unit and integration testing for raw column parsers, train-serve feature parity, malformed record handling, and startup failure modes.
