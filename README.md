# Session Risk Scoring Pipeline

Real-time session risk scoring pipeline that turns raw device/network telemetry into calibrated risk probabilities over Redis Streams, quarantining malformed records without stopping the stream.

---

## How to run it

### Prerequisites
- **Docker (24+)** & **Docker Compose (v2.17+)** — pins **Python 3.11** (`python:3.11-slim`) and **Redis 7** (`redis:7-alpine`); no local Python install required. Ensure the Docker daemon is running first (`docker info`).
- **`make`** — on Windows, run inside **WSL** or **Git Bash** (`MSYSTEM` set) rather than PowerShell/CMD if `sh.exe` is on `PATH`.
- *(Optional local dev)* Python **3.11** + `pip install -r requirements.txt`.

### Fresh checkout to running pipeline

```bash
git clone https://github.com/namkiet/GeoComply-Assignment.git
cd GeoComply-Assignment
cp .env.example .env   # optional; defaults work out of the box
make run               # build image, start Redis + scorer, replay stream, wait & log
make inspect           # summarize scored sessions, top-10 riskiest, and DLQ breakdown
make test              # run pytest inside the pinned Python 3.11 container
make down              # stop containers and remove Redis volume
```

<details>
<summary>Running manually without <code>make</code></summary>

```bash
rm -f output/scored_sessions.csv output/dead_letter.jsonl
docker compose --profile ui down -v --remove-orphans
docker compose build scorer
docker compose up -d redis scorer
docker compose run --rm producer
docker compose wait scorer
docker compose logs scorer
docker compose run --rm --no-deps scorer python -m src.pipeline.inspect_output
docker compose run --rm --no-deps scorer python -m pytest -v
docker compose --profile ui down -v --remove-orphans
```

</details>

### What you should expect to see
1. **`scorer` startup:** `Loaded model 'logreg-v1' (52 features) from /app/artifacts/model.joblib`
2. **`producer` replay:** `Replay complete: published 4430 sessions to 'sessions:raw' in ~0.7s` *(elapsed/latency numbers vary by hardware; row counts are deterministic)*
3. **`scorer` finish:** logs 8 DLQ warnings (`missing_required_field`: 2, `invalid_json_payload`: 2, `invalid_numeric_format`: 4) and exits `0`:
   ```text
   INFO [scorer] Scorer finished: scored=4422 dlq=8 total=4430 elapsed=~4.0s active_elapsed=~0.9s throughput=~1120 msg/s active_throughput=~4990 msg/s e2e_ms(p50=~490, p95=~554, p99=~560)
   ```
   *(Container peak load: `scorer` ~0.69s CPU / ~103–120 MiB RAM; `producer` ~0.78s CPU / ~24 MB RAM; `redis` ~0.40s CPU / ~5.97 MB RAM / ~2,900 ops/s.)*
4. **Outputs:** `output/scored_sessions.csv` (**4,422** rows; **214** / `4.84%` with `risk_score >= 0.5`, each with per-session `top_reasons`) and `output/dead_letter.jsonl` (**8** quarantined rows). `make inspect` also prints train-vs-stream PSI feature drift across the 8 top model drivers.

### Makefile targets & config
| Target | Action |
|---|---|
| `make run` / `make inspect` | Replay `stream_sessions.csv`, wait for drain, and inspect scores, DLQ, and PSI drift |
| `make smoke` | Run pipeline against real Redis and assert `scored=4422`, `dlq=8`, `XPENDING=0` |
| `make chaos` | Verify bad-model fail-fast and mid-flight `SIGKILL` crash recovery against real Redis |
| `make test` / `make train` | Run `pytest` or retrain `artifacts/` (pre-trained artifact already committed) |
| `make ui` | *(Optional)* Launch live web dashboard at `http://localhost:8501` |
| `make down` / `make clean` | Stop stack, remove volumes, and clean `output/` |

All settings live in `src/config.py` with defaults in `.env.example`. `.github/workflows/ci.yml` verifies `make test`, `make smoke`, `make inspect`, `make chaos`, and an idempotent second `make run` on a clean `ubuntu-latest` runner.

---

## The model

### Raw column engineering (`src/features.py`)
`transform_dataframe()` (training) and `extract_session_features()` (streaming) share the exact same 52-feature pipeline (48 numeric, 4 categorical) to prevent training-serving skew:

| Raw column | Transformation & rationale |
|---|---|
| `sensor_payload` | `sp_n_sensors`, 8 `has_sensor_*` flags, and `var`/`n`/`|mean|` stats instead of 24 sparse per-sensor columns (~40–50% null). Suspicious sessions have fewer sensors and lower variance. |
| `granted_permissions` | `perm_count` + 10 `has_perm_*` flags (positive rate rises monotonically from 0.75% at 1 perm to 13.5–23.1% at 8–9 perms); unseen tokens still increment `perm_count`. |
| `event_ts` | Cyclical UTC hour/day (`sin`/`cos`), `is_night_utc` (5.80% vs 3.03% daytime), `is_weekend`. Dropped raw `hour_of_day` (random per-session offset). |
| `client_ua` | 3 regex templates → `ua_format`, `ua_parse_ok`, `ua_os_mismatch`, `ua_build_mismatch`. Dropped `ua_version`/`ua_major` (100% constant per `account_id` → group leakage). |
| Noise & nulls | Dropped `noise_a` (93.8% account variance + train/stream shift), `noise_b`, `noise_c`. Median imputation + missing indicators for `sensor_consistency` (~4.1%) and `battery_level` (~6.5%). |

### Evaluation & expected performance
- **Why `StratifiedGroupKFold(account_id)`:** `sessions_train.csv` has 15,368 rows across 140 accounts (4.20% positive), where **6 persistent accounts generate 90.25% (583/646) of positives**, while `stream_sessions.csv` has **40 completely unseen accounts**. Grouping by account prevents account-ID memorization.
- **Model & metrics (`artifacts/model_meta.json`):** Scaled `LogisticRegression` (`artifacts/model.joblib`, 10.2 KB; top drivers: `sensor_consistency -1.60`, `handshake_ms +1.23`, `sp_var_mean -1.19`, `retry_count +1.13`), scored primarily by **PR-AUC** (4.2% prevalence) plus **ROC-AUC** and **Brier score** (calibration).
- **CV results:** 5-fold Group-CV achieves **PR-AUC `0.9118 ± 0.0352`** (OOF `0.9166`), **ROC-AUC `0.9857 ± 0.0080`**, **Brier `0.0092 ± 0.0034`**. Ungrouped `StratifiedKFold` inflates PR-AUC (`0.9226 ± 0.0099`, `0.9235` with leakage cols) and understates variance by **3.5×**.
- **Unseen stream check:** Flags **4.84%** (`214 / 4,422` at `>= 0.5`), matching training prevalence and isolating high-risk accounts (`acct_0017` mean `0.931`, `acct_0050` mean `0.722`). Train-vs-stream PSI across the 8 top numeric drivers stays `< 0.08` (max `0.0792` on `sensor_consistency`, all `OK`), confirming no major covariate shift.

### What I am least confident about
1. **Small effective positive cluster (`N = 6` persistent accounts):** Generalization to new fraud campaigns depends on how closely new bad actors resemble those 6 profiles.
2. **Subtle isolated positives:** The 63 one-off positives in normal accounts show much milder telemetry shifts (median `handshake_ms` 92.8 vs 228.3 in persistent accounts).
3. **No temporal drift coverage:** Both files span Sep–Oct 2026; future app versions or adversarial shifts are untested.

---

## The pipeline

### Architecture

```mermaid
flowchart TD
    CSV["data/stream_sessions.csv"] -->|"replays in event_ts order (REPLAY_RATE_RPS)"| PROD["producer (producer.py)"]
    PROD -->|"XADD"| RAW["Redis Stream: sessions:raw"]
    RAW -->|"XREADGROUP (scorer-group)"| SCORER["scorer worker (consumer.py)"]
    MODEL["artifacts/model.joblib (validated on boot)"] -->|"validate + score"| SCORER
    SCORER -->|"valid: write + XACK + post-ACK trim"| OUT["output/scored_sessions.csv"]
    SCORER -->|"malformed: quarantine + XACK"| DLQ["Redis sessions:dlq + output/dead_letter.jsonl"]
```

### Design trade-offs, artifact delivery & failure handling
- **Why Redis Streams + Docker Compose:** Decoupled append-only stream, consumer groups (`XACK`), `DLQ` stream, and horizontal scaling in a ~35 MB broker (<2s boot, zero JVM overhead). Trades away Kafka's multi-DC disk durability, stateful windowing, and database sinks.
- **Model delivery & explainability:** Committed `artifacts/model.joblib` + `artifacts/model_meta.json` are mounted into `scorer`. `load_and_validate_model()` checks file integrity, `predict_proba`, `feature_columns` parity, and a 1-row smoke inference **before** joining the consumer group (exits `1` on failure so Redis retains all messages). Each scored row also emits `top_reasons` — the top-3 positive linear log-odds feature contributions (`x_transformed * coef`) for analyst triage.
- **Malformed records:** Caught per message via `FeatureValidationError` (and corrupt-envelope checks). Valid rows run in micro-batches (`BATCH_SIZE=64`) with **per-row fallback** so one inference failure never drops a batch; bad records go to `sessions:dlq` + `output/dead_letter.jsonl` and are `XACK`ed immediately.
- **Lag, recovery & scaling:** Post-ACK trimming checks `XPENDING` (`min_pending`) before trimming above `STREAM_MAXLEN` so unread/pending entries are never lost. Workers default `CONSUMER_NAME` to container hostname (`--scale scorer=3`, `fcntl.flock` on local writes), drain their PEL (`"0"`) idempotently on boot/reconnect before reading `">"` (deduplicating already-flushed `session_id`s), and wait `>= 2.0 / REPLAY_RATE_RPS` before draining out on throttled replays. `make chaos` verifies both bad-model fail-fast and mid-flight `SIGKILL` recovery (`scored=4422`, `unique=4422`, `dlq=8`, `XPENDING=0`) against real Redis.

### Production readiness & future work
- **At 100x scale / production:** Swap Redis Streams for **Kafka** (partitioned by `account_id`) + ClickHouse/Postgres sinks with `session_id` deduplication; load models from MLflow/S3; add `XAUTOCLAIM` PEL reaper, Prometheus metrics (`XPENDING`, DLQ rate, latency), JSON logs, and Redis TLS/ACL.
- **Future work — Stateful per-account scoring:** Because EDA showed **90.25%** of positives repeat within 6 `persistent_acct` accounts, moving from **stateless** per-session scoring to **stateful** rolling windows per `account_id` (tracking recent `handshake_ms`, `sensor_consistency`, `retry_count`, and session velocity in Redis/Flink) should catch repeat actors and borderline sessions much better—deliberately deferred here due to keyed partitioning, TTL/cold-start, out-of-order events, and training-serving state parity complexity.

---

## Assumptions
- **Strict DLQ:** Malformed records are quarantined rather than imputed so corrupted telemetry never produces misleading risk scores.
- **Score semantics & termination:** `risk_score` is `P(label=1 | x)` in `[0, 1]`; `DRAIN_AND_EXIT=true` exits after finite replay drains (set `false` for daemon mode).
