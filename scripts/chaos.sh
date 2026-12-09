#!/usr/bin/env sh
# Live Docker chaos test: verifies bad-model fail-fast and mid-flight SIGKILL PEL recovery.
set -eu

PROD_PID=""
cleanup() {
  if [ -n "$PROD_PID" ]; then
    kill "$PROD_PID" 2>/dev/null || true
    wait "$PROD_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "[chaos] 1/2 Testing fail-fast on corrupt/missing model (messages must remain in Redis)..."
rm -f output/scored_sessions.csv output/dead_letter.jsonl
docker compose --profile ui down -v --remove-orphans
docker compose build scorer
docker compose up -d redis
docker compose exec -T redis redis-cli XADD sessions:raw '*' session_id chaos_probe payload '{}' >/dev/null

if docker compose run --rm -e MODEL_PATH=artifacts/nonexistent.joblib scorer; then
  echo "[chaos] FAIL: scorer exited 0 with nonexistent model" >&2
  exit 1
fi

STREAM_LEN=$(docker compose exec -T redis redis-cli XLEN sessions:raw | tr -d '\r\n')
if [ "$STREAM_LEN" != "1" ] || [ -f output/scored_sessions.csv ]; then
  echo "[chaos] FAIL: expected XLEN=1 and no scored output, got XLEN=$STREAM_LEN" >&2
  exit 1
fi
echo "[chaos] 1/2 OK: scorer exited non-zero and Redis retained all messages (XLEN=$STREAM_LEN)"

echo "[chaos] 2/2 Testing mid-flight SIGKILL crash & PEL recovery against real Redis..."
rm -f output/scored_sessions.csv output/dead_letter.jsonl
docker compose --profile ui down -v --remove-orphans
REPLAY_RATE_RPS=500 docker compose up -d redis scorer
REPLAY_RATE_RPS=500 docker compose run --rm producer &
PROD_PID=$!

ROWS=0
TRIES=0
while [ "$TRIES" -lt 60 ]; do
  if [ -f output/scored_sessions.csv ]; then
    ROWS=$(wc -l < output/scored_sessions.csv | tr -d ' ')
    if [ "$ROWS" -ge 150 ]; then
      break
    fi
  fi
  sleep 0.25
  TRIES=$((TRIES + 1))
done

if [ "$ROWS" -lt 150 ]; then
  echo "[chaos] FAIL: scorer did not produce >=150 rows before kill window (rows=$ROWS)" >&2
  exit 1
fi

echo "[chaos] Sending SIGKILL to scorer mid-flight at ~$((ROWS - 1)) scored rows..."
docker compose kill scorer
sleep 1
echo "[chaos] Restarting scorer to recover PEL and finish stream..."
docker compose start scorer

wait "$PROD_PID"
PROD_PID=""
docker compose wait scorer || (docker compose logs scorer && exit 1)

docker compose run --rm --no-deps -e REDIS_HOST=redis scorer python -c "\
import json, pandas as pd; \
from src.config import load_config; \
from src.pipeline.producer import connect_redis; \
cfg = load_config(); \
pending = connect_redis(cfg).xpending(cfg.stream_key, cfg.consumer_group)['pending']; \
assert pending == 0, f'XPENDING={pending}'; \
df = pd.read_csv(cfg.output_scored_path); \
assert len(df) == 4422 and df['session_id'].nunique() == 4422, f'scored={len(df)} unique={df[\"session_id\"].nunique()}'; \
assert df['risk_score'].notna().all() and ((df['risk_score'] >= 0) & (df['risk_score'] <= 1)).all(); \
dlq = [json.loads(l) for l in cfg.output_dlq_path.read_text(encoding='utf-8').splitlines() if l.strip()]; \
assert len(dlq) == 8 and len({e['session_id'] for e in dlq}) == 8, f'dlq={len(dlq)}'; \
print('CHAOS_OK: bad_model_fail_fast=ok mid_flight_kill_recovery=ok scored=4422 unique=4422 dlq=8 xpending=0')"
