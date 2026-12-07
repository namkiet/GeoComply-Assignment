.PHONY: run inspect test train ui down clean help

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
	@echo   make test     - Run pytest suite inside the pinned Python 3.11 container
	@echo   make train    - Retrain model on data/sessions_train.csv and update artifacts/
	@echo   make ui       - Start Redis + live web dashboard at http://localhost:8501
	@echo   make down     - Stop containers and remove Redis volume
	@echo   make clean    - Tear down containers and remove generated files in output/

run:
	$(RM_OUTPUT)
	docker compose --profile ui down -v --remove-orphans
	docker compose up -d --build redis scorer
	docker compose run --rm producer
	docker compose wait scorer || (docker compose logs scorer && exit 1)
	docker compose logs scorer

inspect:
	docker compose run --rm --no-deps scorer python -m src.pipeline.inspect_output

test:
	docker compose build scorer
	docker compose run --rm --no-deps scorer python -m pytest -v

train:
	docker compose build scorer
	docker compose run --rm --no-deps scorer python -m src.train

ui:
	docker compose --profile ui up -d --build redis dashboard
	@echo Live dashboard running at http://localhost:8501 (run 'make down' to stop)

down:
	docker compose --profile ui down -v --remove-orphans

clean: down
	$(RM_OUTPUT)
