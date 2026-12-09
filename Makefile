.PHONY: run inspect smoke chaos test train ui down clean help

RM_OUTPUT = rm -f output/scored_sessions.csv output/dead_letter.jsonl
ifeq ($(OS),Windows_NT)
ifndef MSYSTEM
RM_OUTPUT = if exist output\scored_sessions.csv del /q output\scored_sessions.csv & if exist output\dead_letter.jsonl del /q output\dead_letter.jsonl
endif
endif

help:
	@echo Targets:
	@echo   make run      - Build images, start Redis + scorer, replay stream, and wait for completion
	@echo   make inspect  - Summarize scored sessions and DLQ entries in output/
	@echo   make smoke    - Run pipeline and assert scored/DLQ counts and XPENDING=0 against real Redis
	@echo   make chaos    - Verify bad-model fail-fast and mid-flight SIGKILL crash recovery against real Redis
	@echo   make test     - Run pytest suite inside the pinned Python 3.11 container
	@echo   make train    - Retrain model on data/sessions_train.csv and update artifacts/
	@echo   make ui       - Start Redis + live web dashboard at http://localhost:8501
	@echo   make down     - Stop containers and remove Redis volume
	@echo   make clean    - Tear down containers and remove generated files in output/

run:
	$(RM_OUTPUT)
	docker compose --profile ui down -v --remove-orphans
	docker compose build scorer
	docker compose up -d redis scorer
	docker compose run --rm producer
	docker compose wait scorer || (docker compose logs scorer && exit 1)
	docker compose logs scorer

inspect:
	docker compose run --rm --no-deps scorer python -m src.pipeline.inspect_output

smoke: run
	docker compose run --rm --no-deps -e REDIS_HOST=redis scorer python -c "import json, pandas as pd; from src.config import load_config; from src.pipeline.producer import connect_redis; cfg = load_config(); pending = connect_redis(cfg).xpending(cfg.stream_key, cfg.consumer_group)['pending']; assert pending == 0, f'XPENDING={pending}'; df = pd.read_csv(cfg.output_scored_path); assert len(df) == 4422 and df['session_id'].nunique() == 4422, f'scored={len(df)}'; assert df['risk_score'].notna().all() and ((df['risk_score'] >= 0) & (df['risk_score'] <= 1)).all(); dlq = [json.loads(l) for l in cfg.output_dlq_path.read_text(encoding='utf-8').splitlines() if l.strip()]; assert len(dlq) == 8, f'dlq={len(dlq)}'; print('SMOKE_OK: scored=4422 unique=4422 dlq=8 xpending=0')"

chaos:
	sh scripts/chaos.sh

test:
	docker compose build scorer
	docker compose run --rm --no-deps scorer python -m pytest -v

train:
	docker compose build scorer
	docker compose run --rm --no-deps scorer python -m src.train

ui:
	docker compose build scorer
	docker compose --profile ui up -d redis dashboard
	@echo Live dashboard running at http://localhost:8501 (run 'make down' to stop)

down:
	docker compose --profile ui down -v --remove-orphans

clean: down
	$(RM_OUTPUT)
