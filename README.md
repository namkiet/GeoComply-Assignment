# Session Risk Scoring Pipeline

Real-time session risk scoring pipeline that detects suspicious user sessions from raw device and network telemetry. The project covers three parts:

1. **Feature engineering & model training:** Transforming raw session fields (`sensor_payload`, `granted_permissions`, `event_ts`, `client_ua`) into structured signals and training a binary classifier to output a session risk score in `[0, 1]`.
2. **Resilient streaming inference:** Replaying incoming sessions as a continuous stream, scoring each valid session in real time, and isolating malformed records without interrupting the pipeline.
3. **Reproducible packaging:** Providing a self-contained, runnable setup with the pre-trained model artifact so the pipeline can be executed from a fresh checkout.

> **Status:** Work in progress — documentation outline.

---

## How to run it

### Prerequisites
- _TBD: Runtime version and required system tools._

### Commands
_TBD: Exact ordered commands from fresh checkout to running pipeline._

### Expected output
_TBD: What you should see in logs and output files when the pipeline is running._

### Manual steps
_TBD: Any steps that cannot be automated (if applicable)._

---

## The model

### Feature engineering on raw columns
- `sensor_payload`: _TBD_
- `granted_permissions`: _TBD_
- `event_ts`: _TBD_
- `client_ua`: _TBD_

### Evaluation strategy and why
- _TBD: Validation split design, metrics chosen, and rationale._

### Expected performance on unseen data
- _TBD: Cross-validation metrics and expected generalization._

### What I am least confident about
- _TBD: Key limitations, data caveats, and failure risks._

---

## The pipeline

### Architecture
_TBD: System diagram and component overview._

### Design choice, trade-offs, and 100x scale
- _TBD: Why this design was chosen, what was traded away, and how it would evolve at 100x volume._

### Model artifact delivery
- _TBD: How the trained artifact moves from training into the running pipeline._

### Failure behavior
- **Malformed record:** _TBD_
- **Model fails to load:** _TBD_
- **Consumer falls behind:** _TBD_

### Production readiness
- _TBD: What would need to be added before running in production._

---

## Assumptions
- _TBD: Reasonable assumptions made under ambiguity._
