# Session Risk Scoring Pipeline

Real-time session risk scoring pipeline that detects suspicious user sessions from raw device and network telemetry. The project covers three parts:

1. **Feature engineering & model training:** Transforming raw session fields (`sensor_payload`, `granted_permissions`, `event_ts`, `client_ua`) into structured signals and training a baseline binary classifier (`logreg-v1`) evaluated against account-level leakage.
2. **Resilient streaming inference:** Replaying incoming sessions in order through Redis Streams, scoring valid sessions in real time, and quarantining malformed records to a Dead-Letter Queue (DLQ) without stopping the pipeline.
3. **Reproducible packaging:** Shipping the pre-trained model artifact, pinned dependencies, Docker Compose stack, and `Makefile` so the full pipeline runs from a fresh checkout.

---

## How to run it

### Prerequisites
- **Docker** (24+) & **Docker Compose** (v2.17+, for `docker compose wait`) — the container uses `python:3.11-slim` (Python **3.11**) and **Redis 7 (`redis:7-alpine`)**, so no local Python setup is required.
- **`make`** (pre-installed on Linux/macOS; on Windows, run `make` inside **WSL** or **Git Bash** where `MSYSTEM` is set — avoid running `make` from PowerShell/CMD when `sh.exe` from Git for Windows is on `PATH`, since `Makefile`'s non-MSYS Windows cleanup uses `cmd.exe` syntax — or run the manual `docker compose` commands below).
- *(Optional, for local development without Docker)* Python **3.11** with `pip install -r requirements.txt`.

### Exact commands (fresh checkout to running pipeline)

```bash
# 1. Clone the repository
git clone <PUBLIC_REPO_URL>
cd <REPO_DIR>

# 2. (Optional) Copy default environment configuration
cp .env.example .env

# 3. Build image, start Redis + scorer, replay stream_sessions.csv, and wait for completion
make run

# 4. Inspect scored output summary and quarantined malformed records
make inspect

# 5. Run automated unit and integration tests inside the pinned Python 3.11 container
make test

# 6. Stop containers and remove Redis volume
make down
```

### Manual steps (if `make` is unavailable or Docker daemon is stopped)
- **Start Docker daemon first:** On macOS/Windows, ensure Docker Desktop is running (`docker info` succeeds) before running `make run`.
- **Running without `make`:** Replace `make run` with:
  ```bash
  rm -f output/scored_sessions.csv output/dead_letter.jsonl
  docker compose --profile ui down -v --remove-orphans
  docker compose build scorer
  docker compose up -d redis scorer
  docker compose run --rm producer
  docker compose wait scorer
  docker compose logs scorer
  ```
  And replace `make test` / `make inspect` / `make down` with:
  ```bash
  docker compose run --rm --no-deps scorer python -m pytest -v
  docker compose run --rm --no-deps scorer python -m src.pipeline.inspect_output
  docker compose --profile ui down -v --remove-orphans
  ```

### What you should expect to see
1. **`scorer`** loads and validates `artifacts/model.joblib` on startup:
   ```text
   INFO [scorer] Loaded model 'logreg-v1' (52 features) from /app/artifacts/model.joblib
   ```
2. **`producer`** replays all **4,430** rows from `data/stream_sessions.csv` in `event_ts` order into Redis Stream `sessions:raw`:
   ```text
   INFO [producer] Replay complete: published 4430 sessions to 'sessions:raw' in ~0.7s
   ```
3. **`scorer`** logs structured warnings for the **8** malformed records, isolates them into general format-error categories (`missing_required_field`, `invalid_json_payload`, `invalid_numeric_format`), and finishes cleanly (`exit 0`) once the stream drains:
   ```text
   WARNING [scorer] Quarantined session_id=h_001175 category=missing_required_field field=event_ts ...
   ...
   INFO [scorer] Scorer finished: scored=4422 dlq=8 total=4430 elapsed=~4.0s active_elapsed=~0.9s throughput=~1120 msg/s active_throughput=~4990 msg/s e2e_ms(p50=~490, p95=~554, p99=~560)
   ```
   *(Measured Docker container load during full-speed replay: `scorer` ~0.69s CPU / ~103–120 MiB RAM; `producer` ~0.78s CPU / ~24 MB peak RAM; `redis` ~0.40s CPU, ~5.97 MB `used_memory` peak, ~2,900 ops/s.)*
4. Two inspectable output files are written under `output/`:
   - `output/scored_sessions.csv`: **4,422** rows (`session_id`, `account_id`, `event_ts`, `risk_score`, `model_version`, `scored_at`), with 214 sessions (`4.84%`) scoring `>= 0.5`.
   - `output/dead_letter.jsonl`: **8** quarantined malformed records grouped by `error_category` (`invalid_numeric_format`: 4, `missing_required_field`: 2, `invalid_json_payload`: 2).

### Makefile targets & environment variables

| Target | Purpose |
|---|---|
| `make run` | Clean previous `output/`, build image, start Redis + scorer, replay stream, wait & print logs |
| `make inspect` | Print scored distribution, top-10 riskiest sessions, and DLQ breakdown |
| `make smoke` | Run `make run` and assert `scored=4422` unique, `dlq=8`, and `XPENDING=0` against real Redis |
| `make test` | Run `pytest` inside the pinned Python 3.11 container |
| `make train` | Retrain `artifacts/model.joblib` & `artifacts/model_meta.json` (not required to run) |
| `make ui` | *(Optional)* Start Redis + live web dashboard at `http://localhost:8501` (with stream replay, system load & grouped DLQ) |
| `make down` | Stop containers and remove Redis volumes |
| `make clean` | Run `make down` and delete generated files in `output/` |

All paths, broker settings, and worker tuning live in `src/config.py` with defaults documented in `.env.example` (e.g., `REPLAY_RATE_RPS=0`, `DRAIN_AND_EXIT=true`, `STREAM_MAXLEN=10000`). On every push/PR, `.github/workflows/ci.yml` verifies a clean `ubuntu-latest` run via `make test`, `make smoke` (real Redis, asserting `XPENDING=0`, `4422` scored, `8` DLQ), `make inspect`, and an idempotent second `make run`.

---

## The model

### Feature engineering on raw columns
All transformations live in `src/features.py` and are executed identically by `transform_dataframe()` (training) and `extract_session_features()` (streaming) to prevent training-serving skew (52 features total: 48 numeric, 4 categorical):

1. **`sensor_payload` (JSON):** Parsed into sensor count (`sp_n_sensors`), 8 binary presence indicators (`has_sensor_accel`, `has_sensor_baro`, `has_sensor_grav`, `has_sensor_gyro`, `has_sensor_light`, `has_sensor_mag`, `has_sensor_prox`, `has_sensor_rot`), variance statistics (`sp_var_mean`, `sp_var_min`, `sp_var_max`, `sp_var_std`), sample counts (`sp_n_total`, `sp_n_min`, `sp_n_mean`), and mean absolute value (`sp_mean_abs`). Suspicious sessions report fewer sensors (median 4 vs 5) and noticeably lower reading variance (median `sp_var_mean` 0.76 vs 1.00). Instead of expanding `mean`/`var`/`n` per sensor into 24 mostly-null columns (~40–50% missing per row), presence flags + aggregate stats preserve both availability and variance signal without sparse imputation noise.
2. **`granted_permissions` (`;`-delimited list):** Extracted into total permission count (`perm_count`) plus 10 multi-hot flags (`has_perm_*`). Risk increases monotonically with `perm_count` (from 0.75% at 1 permission to 13.5–23.1% at 8–9 permissions). Unseen tokens in future data are still counted in `perm_count` without failing.
3. **`event_ts` (ISO-8601 UTC):** Converted to cyclical UTC hour (`utc_hour_sin`, `utc_hour_cos`), `is_night_utc` (20:00–06:59 UTC, where positive rate is 5.80% vs 3.03% daytime), and cyclical day-of-week (`dow_sin`, `dow_cos`, `is_weekend`). The raw `hour_of_day` column is dropped because EDA showed `(hour_of_day - utc_hour) % 24` varies across ~23.7 distinct offsets per account (random per-session noise).
4. **`client_ua` (inconsistent client string):** Normalized via three regex templates covering 100% of observed strings (`gcapp-X.Y.Z-BUILD OS`, `GCApp/X.Y.Z (OS; build=BUILD)`, `OS GCApp vX.Y.Z [BUILD]`) into `ua_format`, `ua_parse_ok`, `ua_os_mismatch`, and `ua_build_mismatch`. **Deliberate exclusion:** raw app version (`ua_version` / `ua_major`) is 100% constant per `account_id` in training; inside the 134 normal accounts, `ua_major=6` actually reverses correlation (`-0.0159`) compared to full-dataset correlation (`+0.1463`) caused by 3 persistent bad accounts happening to run `6.x`. Excluding `ua_version` prevents account-ID memorization.
5. **Excluded noise & missing values:** `noise_a` has 93.8% of its variance explained by `account_id` and exhibits strong train-vs-stream covariate shift (median `+0.262` in train vs `-0.591` in stream); `noise_b` and `noise_c` show near-zero correlation. All three `noise_*` columns are excluded. Missing values in `sensor_consistency` (~4.1%) and `battery_level` (~6.5%) are handled via median imputation with missingness indicators (`SimpleImputer(..., add_indicator=True)`).

### Evaluation strategy and why
- **Data structure finding:** `sessions_train.csv` contains **15,368** sessions across **140** accounts (4.20% positive), where **6 persistent accounts produce 90.25% (583/646) of all positive labels** (86–92% positive rate each), while 48 normal accounts contribute 63 isolated positives (`9.75%`) and 86 accounts are 100% clean. Meanwhile, `stream_sessions.csv` contains **40 completely unseen accounts** (0% overlap).
- **Validation scheme:** 5-fold **`StratifiedGroupKFold` grouped by `account_id`** so all sessions of an account stay in either train or validation.
- **Metrics:** **PR-AUC** (primary, since 4.2% prevalence makes accuracy and ROC-AUC optimistic), **ROC-AUC**, and **Brier score** (calibration matters because downstream consumers threshold or rank continuous risk scores).
- **Model choice:** Standard-scaled `LogisticRegression` inside a `scikit-learn` `Pipeline` (`artifacts/model.joblib`, 10.2 KB) — matches the assignment's baseline guidance, exposes interpretable coefficients (`handshake_ms +1.23`, `retry_count +1.13`, `sensor_consistency -1.60`, `sp_var_mean -1.19`), and achieves sub-millisecond per-session inference.

### Expected performance on unseen data
Measured in `artifacts/model_meta.json`:
- **5-fold Account-Grouped CV (`StratifiedGroupKFold`):**
  - PR-AUC = **`0.9118 ± 0.0352`** (fold range `0.8649`–`0.9634`; out-of-fold PR-AUC = `0.9166`)
  - ROC-AUC = **`0.9857 ± 0.0080`** (OOF ROC-AUC = `0.9865`)
  - Brier score = **`0.0092 ± 0.0034`**
- **Ungrouped 5-fold `StratifiedKFold` contrast:**
  - Clean features: PR-AUC = `0.9226 ± 0.0099`
  - Including leakage columns (`noise_a`, `ua_major`): PR-AUC = `0.9235 ± 0.0089`
  - Notice ungrouped CV understates fold-to-fold variance by **3.5×** (`0.0099` vs `0.0352`), masking the risk of account-level overfitting.
- On `stream_sessions.csv` (same Sep–Oct 2026 window, unseen accounts), the model flags **4.84%** (`214 / 4,422`) of valid sessions at `>= 0.5`, closely matching the 4.20% training prevalence and strongly separating high-risk stream accounts (e.g., `acct_0017` mean `0.931`, `acct_0050` mean `0.722`).

### What I am least confident about
1. **Effective cluster sample size (`N = 6` persistent accounts):** Because 90.25% of training positives come from just 6 accounts, real-world precision/recall on a new batch of 40 accounts depends heavily on how closely new bad actors resemble those 6 profiles.
2. **Recall on isolated one-off positives:** The 63 isolated positives inside normal accounts show much milder feature shifts (e.g., median `handshake_ms` 92.8 vs 57.8, `sensor_consistency` 0.623 vs 0.860) than the 583 persistent-account positives (228.3, 0.152). A linear model calibrated on the full dataset is likely conservative on subtle single-session anomalies.
3. **No temporal drift coverage:** Both files cover Sep–Oct 2026; performance under future app releases, shifting OS distributions, or adversarial evasion is untested.

---

## The pipeline

### Architecture

```text
  data/stream_sessions.csv
            │
            ▼ (replays in event_ts order, configurable REPLAY_RATE_RPS)
   ┌─────────────────┐            XADD                     ┌────────────────────────┐
   │    producer     │ ───────────────────────────────► │  Redis Stream          │
   │  (producer.py)  │                                  │  "sessions:raw"        │
   └─────────────────┘                                  └───────────┬────────────┘
                                                                    │ XREADGROUP
                                                                    │ ("scorer-group")
                                                                    ▼
   ┌────────────────────────┐    validate + parse       ┌────────────────────────┐
   │  artifacts/model.joblib│ ────────────────────────► │    scorer worker       │
   │  (validated on boot)   │                           │    (consumer.py)       │
   └────────────────────────┘                           └─────┬────────────┬─────┘
                                                    valid     │            │ malformed
                                                              ▼            ▼
                                                  output/scored_       Redis "sessions:dlq"
                                                  sessions.csv         + output/dead_letter.jsonl
                                                  + XACK (+ post-ACK   + XACK
                                                    STREAM_MAXLEN trim)
```

### Design choice, trade-offs, and 100x scale
- **Why Redis Streams + Docker Compose:** Provides decoupled broker semantics (append-only log, consumer groups, `XACK` at-least-once delivery, `MAXLEN` trimming, DLQ stream, horizontal scaling) in a ~35MB broker image that starts in <2s on any machine without JVM/Zookeeper overhead.
- **What I traded away:**
  - Single-node in-memory broker (lower multi-DC durability and shorter retention than disk-backed Kafka).
  - Stateless per-session scoring (no sliding-window account aggregates, avoiding stateful store ops and cold-start complexity).
  - Local CSV/JSONL sinks instead of a database or downstream event bus.
- **At 100x volume (or with more time):** Replace Redis Streams with **Kafka** partitioned by `account_id` (preserving per-account ordering and multi-day replay), add a stateful stream processor (**Flink** or Kafka Streams + RocksDB/Redis feature store) for sliding-window account velocity features, vectorize/micro-batch inference on autoscaled consumer pods (or ONNX Runtime), and emit scores to a downstream Kafka topic + ClickHouse/BigQuery sink.

### Model artifact delivery
- `src/train.py` serializes the full preprocessing + `LogisticRegression` `Pipeline` to `artifacts/model.joblib` alongside `artifacts/model_meta.json`.
- Both files are committed in the repository and mounted into the `scorer` container (`./artifacts:/app/artifacts`) via `MODEL_PATH` / `MODEL_META_PATH`.
- On startup, `consumer.py` calls `load_and_validate_model()`, which verifies file readability, `predict_proba` interface, `feature_columns` alignment with `src/features.py`, and a 1-row smoke inference before subscribing to Redis.

### Failure behavior
- **Malformed record** (missing required fields, malformed timestamps, invalid/truncated JSON payloads, non-numeric values, out-of-range ratios/counts, or corrupt stream envelopes): Caught generically per-message by `score_raw_message()` via schema-driven `FeatureValidationError(category, field, detail)`. Valid rows are scored in micro-batches (`BATCH_SIZE=64`) with automatic per-row fallback so a single inference failure never poisons the rest of the batch. The worker logs a warning, writes the raw payload + `error_category` + `field` + `error_detail` to both Redis `sessions:dlq` and `output/dead_letter.jsonl`, `XACK`s the message so it never blocks the consumer group, and continues immediately.
- **Model fails to load** (missing file, corrupt pickle/joblib, schema mismatch): **Fail-fast at startup** — `consumer.py` logs an error and exits with status `1` *before* creating the consumer group or calling `XREADGROUP`, leaving messages safely buffered in Redis.
- **Consumer falls behind:** Redis buffers unread entries in `sessions:raw`, and post-ACK trimming checks `XPENDING` (`min_pending`) before deleting entries above `STREAM_MAXLEN` so unread or pending records are never dropped. Because consumption uses a consumer group (`scorer-group`) and `CONSUMER_NAME` defaults to each container's hostname when unset, workers can scale horizontally (`docker compose up --scale scorer=3`, with `fcntl.flock` guarding local CSV/JSONL appends); on startup or after a `RedisError` reconnect, workers drain their PEL (`"0"`) before reading new messages (`">"`), and throttled replays wait at least `2.0 / REPLAY_RATE_RPS` seconds before draining out. *(Note: local `output/*.csv` append assumes a single writer in local runs — production replaces local files with a shared database or downstream topic.)*

### Production readiness
- **Model registry & zero-downtime reloads:** Load versioned artifacts from MLflow/S3 with canary/shadow scoring instead of committing binaries in Git.
- **Observability:** Export Prometheus metrics (scoring latency p50/p95/p99, consumer lag `XPENDING`, DLQ rate, score drift) and centralized JSON logs with alerts on DLQ spikes.
- **Idempotency & durable sinks:** Deduplicate by `session_id` (since at-least-once delivery can replay a message after a crash) and write to a transactional/append-only store or downstream topic instead of local files.
- **PEL reaper:** Add a background `XAUTOCLAIM` loop to reclaim messages stuck in crashed workers' PELs.
- **Security & governance:** Enable Redis TLS/ACL authentication, PII/account hashing, and periodic evaluation/retraining as delayed fraud labels arrive.

---

## Assumptions
- **Strict DLQ for malformed records:** Malformed records are quarantined to `output/dead_letter.jsonl` and excluded from `output/scored_sessions.csv` rather than imputed/guessed, preventing corrupted telemetry from producing misleading risk scores.
- **Risk score semantics:** `risk_score` is the calibrated positive-class probability `P(label=1 | x)` in `[0, 1]`.
- **Finite stream termination (`DRAIN_AND_EXIT=true`):** Since `stream_sessions.csv` is a finite replay dataset, the scorer exits cleanly once replay finishes and `IDLE_EXIT_POLLS` consecutive empty reads occur; setting `DRAIN_AND_EXIT=false` runs it as a continuous daemon.
- **Clean-machine execution via Docker:** Packaging Python 3.11 and Redis 7 inside Docker Compose avoids cross-OS dependency/wheel drift while keeping a single `make run` entrypoint.
