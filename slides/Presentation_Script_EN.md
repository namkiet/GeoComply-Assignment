# Presentation Script (Click-by-Click) — Session Risk Scoring Pipeline (15–20 min)

> **How to use:** Each **`[Click X]`** is **one mouse click** in the `.pptx` deck — **click and say that exact line**, so you never click in silence or click many times before speaking.
> **Pacing:** ~15 minutes for Slides 1–12 (+ Q&A notes for Appendix Slides 13–18: A1–A6).

---

## Slide 1 — Title Slide *(0 clicks · ~0:45)*
- **On slide open:** Hi everyone. Today I'll walk through my real-time **Session Risk Scoring** pipeline. Because the assignment focuses on **Part 2 (reliable streaming)** and **Part 3 (clean-machine reproducibility)**, every system choice later on comes directly from what I found in the data in **Part 1**. I'll spend the first 4 to 5 minutes on data and modeling, then focus on the streaming design, crash recovery, and how to scale this to production.

---

## Slide 2 — Executive Overview & Outcomes *(4 clicks · ~1:15)*
- **On slide open:** Here is the high-level summary of what the system actually achieved.
- **`[Click 1]`** *(KPI cards)*: The model reaches **0.9118 PR-AUC** on account-grouped cross-validation, scores all **4,422 valid sessions** at nearly **5,000 messages per second**, and passes **4 layers of CI checks**, including a live crash test.
- **`[Click 2]`** *(Part 1)*: In Part 1, we built **52 clean features**, removed 3 leakage columns, and verified zero account overlap between training and the stream.
- **`[Click 3]`** *(Part 2)*: In Part 2, **Redis Streams** runs with 3 startup safety checks, micro-batches of 64, and a **DLQ that isolates 8 bad rows** with zero crashes.
- **`[Click 4]`** *(Part 3)*: Everything runs with **one Makefile command on Docker**, keeps feature drift PSI below **0.08**, and includes a live monitoring dashboard.

---

## Slide 3 — Fraud Regimes & Leakage Traps *(4 clicks · ~1:30)*
- **`[Click 1]`** *(Bi-modal fraud)*: The biggest finding in the training data is strong clustering: **90.25% of fraud comes from just 6 persistent accounts**, while **all 40 accounts in the stream are completely unseen**.
- **`[Click 2]`** *(3 leakage traps)*: If we used a random split, the model would memorize those 6 accounts using **3 trap columns**: `ua_version` is 100% constant per account, `noise_a` has 93.8% between-account variance and shifts heavily in the stream, and `hour_of_day` is just a noisy local offset.
- **`[Click 3]`** *(CV chart)*: As the chart shows, random CV gives an inflated score and **hides 3.5× more fold variance** than **Account-Grouped CV**.
- **`[Click 4]`** *(Drives Part 2 & 3)*: These two findings directly pushed us to add **PSI drift checks** in Part 3, and point to **account-level stateful features** as the top future upgrade.

---

## Slide 4 — Raw-Column Feature Engineering *(14 clicks · ~2:15)*
- **On slide open:** To turn 4 messy raw columns into **52 clean features**, here is how each column is processed:
- **`[Click 1]`** *(Show Box 1: Sensor JSON Payload)*: First is **Sensor JSON Payload** — instead of creating 24 sparse columns that are nearly half empty, we extract **17 summary and presence features**.
- **`[Click 2]`** *(Show Example 1)*: In this example on the right, a nested JSON with only 3 active sensors becomes a clean, dense numeric vector with zero nulls.
- **`[Click 3]`** *(Hide Example 1)*: That way, any model can use it directly without missing-value headaches.
- **`[Click 4]`** *(Show Box 2: Granted Permissions)*: Next is **Granted Permissions** — turned into **11 features**: total count plus 10 binary flags, where fraud rate rises from 0.75% to 23.1%.
- **`[Click 5]`** *(Show Example 2)*: As shown here, even if a brand-new permission like `future.ble` appears in the stream, `perm_count` still counts it **without breaking the 11-column schema**.
- **`[Click 6]`** *(Hide Example 2)*: This keeps the pipeline safe when new OS permissions roll out.
- **`[Click 7]`** *(Show Box 3: Event UTC Timestamp)*: Third is **Event UTC Timestamp** — we drop the noisy local hour and build **6 cyclical and risk features**.
- **`[Click 8]`** *(Show Example 3)*: The example shows how an ISO timestamp becomes smooth `sin/cos` pairs, so 23:00 and 00:00 stay close together.
- **`[Click 9]`** *(Hide Example 3)*: And `is_night_utc` captures the time window where fraud is almost twice as high.
- **`[Click 10]`** *(Show Box 4: Client User-Agent)*: Last is **Client User-Agent** — parsed into **4 features** across 3 regex templates.
- **`[Click 11]`** *(Show Example 4)*: Here, the UA string claims `Android` while `os_family` is `iOS`, so `ua_os_mismatch` flags it immediately — and we drop the app version `4.2.1` to avoid leakage.
- **`[Click 12]`** *(Hide Example 4)*: This catches device spoofing without memorizing app versions.
- **`[Click 13]`** *(Show Zero Train-Serve Skew)*: Crucially, both offline training and the live worker call the **exact same single-record function**, locking all 52 features.
- **`[Click 14]`** *(Show EDA Stream Audit)*: Running this function early on the stream also caught **8 malformed rows** ahead of time, which shaped our strict DLQ policy in Part 2.

---

## Slide 5 — Modeling & Explainability *(3 clicks · ~1:00)*
- **`[Click 1]`** *(Top Drivers chart)*: Here are the strongest risk and protective signals — the weights match domain intuition, like UA mismatches and permission counts.
- **`[Click 2]`** *(CV & Calibration table)*: I used **L2-regularized Logistic Regression**, hitting **0.9857 ROC-AUC** and **0.0092 Brier score**, meaning the output is already a well-calibrated probability.
- **`[Click 3]`** *(Why this enables Part 2)*: Keeping it linear and pure scikit-learn directly helps Part 2: we get **top-3 risk reasons per session** with zero SHAP overhead, a tiny **10.2 KB** model with no C++ Docker issues, and **~5,000 msg/s** throughput.

---

## Slide 6 — Architecture & Design Trade-offs *(6 clicks · ~1:30)*
- **On slide open:** Moving to Part 2 — here is how the streaming pipeline works end to end.
- **`[Click 1]`** *(Box 1: Replay Producer)*: First, the **Replay Producer** streams all 4,430 sessions in UTC order with an ingest timestamp.
- **`[Click 2]`** *(Arrow + Box 2: Redis Streams)*: Events land in **Redis Streams**, which gives us a durable queue with consumer groups and pending tracking.
- **`[Click 3]`** *(Arrow + Box 3: Scorer Worker)*: The **Scorer Worker** reads 64-row micro-batches, scores them, and attaches the top-3 risk drivers.
- **`[Click 4]`** *(Arrow + Box 4: Scored CSV Sink)*: All **4,422 valid scores** are flushed to the CSV sink before being acknowledged.
- **`[Click 5]`** *(DLQ branch)*: Meanwhile, the **8 corrupt rows** are routed to a separate **DLQ stream and JSONL file** so they never block valid traffic.
- **`[Click 6]`** *(Trade-off table)*: I chose **Redis Streams** as the sweet spot: unlike plain HTTP, it decouples producer and workers; unlike Kafka or Flink, it runs in a **~35 MB image** that boots in under **2 seconds** with no JVM, while keeping the right semantics to upgrade to Kafka later.

---

## Slide 7 — Model Lifecycle & Fail-Fast Safety *(6 clicks · ~1:15)*
- **On slide open:** To make sure a bad model never corrupts live scoring, the worker runs **3 fail-fast checks** before touching Redis.
- **`[Click 1]`** *(Gate 1: Integrity)*: Gate 1 checks that the model file exists and loads cleanly.
- **`[Click 2]`** *(Gate 2: Parity)*: Gate 2 verifies an **exact 52-column match** between training metadata and serving code.
- **`[Click 3]`** *(Gate 3: Smoke)*: Gate 3 runs a **1-row synthetic test** to confirm the output is a valid number between 0 and 1.
- **`[Click 4]`** *(PASS path)*: Only when all 3 pass does the worker join the consumer group and start reading.
- **`[Click 5]`** *(FAIL path)*: If any check fails, the worker **exits immediately**, and Redis keeps **100% of messages** untouched in the queue.
- **`[Click 6]`** *(Lineage bar)*: With the artifact and manifest bundled into the container, training-to-serving lineage stays locked.

---

## Slide 8 — Fault Isolation & Strict DLQ *(8 clicks · ~1:20)*
- **On slide open:** Here is how the worker handles bad payloads without dropping good ones.
- **`[Click 1]`** *(1. Stream Envelope)*: The worker pulls a raw batch of up to 64 messages from the consumer group.
- **`[Click 2]`** *(2. Schema & Type Gate)*: The validation gate filters out broken timestamps, bad JSON, or non-numeric strings up front.
- **`[Click 3]`** *(3. Batch Scoring)*: Clean rows go into **vectorized 64-row batch scoring**.
- **`[Click 4]`** *(Valid Output)*: All **4,422 valid sessions** are written to CSV and ACKed.
- **`[Click 5]`** *(Per-Row Fallback)*: If a batch hits an unexpected error, the worker **falls back to scoring row by row**, saving the other **63 healthy rows** in that batch.
- **`[Click 6]`** *(DLQ Quarantine)*: Any failing row is logged to the DLQ stream and JSONL with its error reason, then **ACKed immediately** so it doesn't loop.
- **`[Click 7]`** *(Why Strict Quarantine)*: We quarantine bad rows instead of guessing values, because silent imputation can distort risk scores.
- **`[Click 8]`** *(Measured Audit)*: In the live run, it caught **8 out of 4,430 rows**: 4 bad numbers, 2 broken JSONs, and 2 empty timestamps — matching our EDA 100%.

---

## Slide 9 — Operational Resilience *(4 clicks · ~1:20)*
- **`[Click 1]`** *(1. Crash Recovery)*: To survive crashes without losing or duplicating data, the worker **writes and flushes to disk under a file lock before sending `XACK`** to Redis. After a `SIGKILL`, it reads the **pending list first**, then new messages, and deduplicates by `session_id`.
- **`[Click 2]`** *(2. Lag Protection)*: To bound memory without dropping messages for slow workers, stream trimming always checks the **earliest pending ID** first.
- **`[Click 3]`** *(3. Worker Scaling)*: Each scaled container uses its **hostname as a unique Consumer ID**, so multiple workers can share load in parallel.
- **`[Click 4]`** *(Invariant bar)*: After every run and every chaos kill test, we verify the exact invariant: **4,422 scored + 8 DLQ = 4,430, zero duplicates**.

---

## Slide 10 — Clean-Machine Execution & CI *(5 clicks · ~1:15)*
- **`[Click 1]`** *(Setup)*: In Part 3, the stack is pinned to **Python 3.11 and Redis 7 in Docker Compose**, runnable with **one Makefile command**.
- **`[Click 2]`** *(Layer 1)*: On a clean Ubuntu CI runner, Layer 1 runs **20 unit and integration tests** covering feature parity, DLQ, and idempotency.
- **`[Click 3]`** *(Layer 2)*: Layer 2 runs a **live Redis smoke test** replaying all 4,430 events.
- **`[Click 4]`** *(Layer 3)*: Layer 3 runs **live Docker chaos tests**: verifying the missing-model gate and **sending `SIGKILL` mid-flight** to confirm clean recovery.
- **`[Click 5]`** *(Layer 4)*: Layer 4 runs a second pass to prove **idempotent results**, enforced automatically on every push.

---

## Slide 11 — Observability & Drift Monitoring *(3 clicks · ~1:15)*
- **`[Click 1]`** *(PSI chart)*: Checking our Part 1 drift concern: **all top 8 numeric features have PSI below 0.08**, well inside the `< 0.10` safe zone.
- **`[Click 2]`** *(Unseen Stream table)*: Across the 40 unseen accounts, **4.84%** are flagged at 0.5 — very close to the **4.20%** training rate — with high-risk accounts averaging **0.931**.
- **`[Click 3]`** *(Dashboard)*: Beyond the CLI, I built a **Live Operations Dashboard** showing score distributions, throughput, DLQ errors, and per-session risk drivers.

---

## Slide 12 — Closing & Q&A *(0 clicks · ~0:30)*
- **On slide open:** Thank you for listening. I'm happy to dive deeper into any design trade-off, run a live demo of the **Operations Dashboard** or the **SIGKILL chaos test** on Redis, or open our 6 appendix slides (covering model choice, thresholds, boundaries, and the Kafka scaling roadmap) if you have questions.

---

## Appendix Q&A (Slides 13–18 · Open on demand)
- **Slide 13 · Appendix A1 (Why Logistic Regression over XGBoost/LightGBM? · 0 clicks):** With only 6 persistent bad accounts, tree models easily overfit those 6 accounts. L2 Logistic Regression gives calibrated probabilities (`0.0092 Brier`), instant top-3 risk drivers with ~0ms overhead, and a `10.2 KB` package with zero C++/OpenMP Docker issues. Once we add stateful window features, I'd benchmark GBDT for the 63 isolated cases.
- **Slide 14 · Appendix A2 (Decision Thresholds · 0 clicks):** The `0.5` mark is just a baseline check (`4.84%` vs `4.20%`). In production, use 3 tiers: `< 0.30` auto-allow, `0.30–0.70` step-up auth or manual review with top-3 drivers, `>= 0.70` auto-restrict.
- **Slide 15 · Appendix A3 (Single-Host vs. Multi-Host Gaps · 0 clicks):** File locks and in-memory `seen_sessions` are deliberate simplifications for single-host Docker Compose; multi-host production maps directly to DB upserts on `session_id` and `XAUTOCLAIM`/Kafka.
- **Slide 16 · Appendix A4 (52 Features & 8 DLQ Rows Audit · 0 clicks):** Full reference of all 48 numeric + 4 categorical features (after dropping 7 ID/leakage columns) and the exact 8 malformed stream rows.

### Slide 17 · Appendix A5 — Honest Boundaries & Assumptions *(6 clicks)*
- **On slide open:** Being upfront about the limits of this solution:
- **`[Click 1]`** *(Least Confident #1)*: First, **90.25% of training fraud** comes from just **6 persistent accounts**, so brand-new attack patterns could reduce recall.
- **`[Click 2]`** *(Least Confident #2)*: Second, the **63 isolated positives** in normal accounts have weaker signals that a single-session linear model can miss.
- **`[Click 3]`** *(Least Confident #3)*: Third, both datasets only cover **Sep–Oct 2026**, so long-term seasonal drift isn't tested yet.
- **`[Click 4]`** *(Assumption #1)*: For operational assumptions, we enforce **strict DLQ quarantine** instead of guessing missing fields.
- **`[Click 5]`** *(Assumption #2)*: Scores are **calibrated probabilities** meant for tiered actions, not a hard 0.5 cutoff.
- **`[Click 6]`** *(Assumption #3)*: And the worker defaults to **drain-and-exit** on finite replay, with a flag to run as a continuous daemon.

### Slide 18 · Appendix A6 — Production Roadmap (100× Scale / Kafka) *(4 clicks)*
- **`[Click 1]`** *(Stage 1: Delivered Now)*: Today we have a solid, crash-safe **stateless baseline** on Redis Streams and single-host Docker.
- **`[Click 2]`** *(Stage 2: 100× Scale Infra)*: At **100× scale**, we swap Redis for **Kafka partitioned by `account_id`**, replace local CSVs with **Postgres or ClickHouse** upserts on `session_id`, load models from **MLflow** with canary rollouts, add dead-pod recovery (`XAUTOCLAIM`), plus **Prometheus and TLS**.
- **`[Click 3]`** *(Stage 3: Highest-Value ML)*: On the ML side, our Part 1 finding of **90.25% repeat account fraud** shows the highest-value upgrade is adding **stateful sliding-window features per `account_id`**.
- **`[Click 4]`** *(Engineering Judgment)*: For a 3-day assignment, I intentionally kept the baseline stateless to ship a rock-solid system without online/offline state skew.
