.PHONY: run inspect test train down clean help

help:
	@echo "Targets:"
	@echo "  make run      - Build images, start Redis + scorer, replay stream, and wait for completion"
	@echo "  make inspect  - Summarize scored sessions and DLQ entries in output/"
	@echo "  make test     - Run pytest suite inside the pinned Python 3.11 container"
	@echo "  make train    - Retrain model on data/sessions_train.csv and update artifacts/"
	@echo "  make down     - Stop containers and remove Redis volume"
	@echo "  make clean    - Tear down containers and remove generated files in output/"

run:
	rm -f output/scored_sessions.csv output/dead_letter.jsonl
	docker compose down -v --remove-orphans
	docker compose up -d --build redis scorer
	docker compose run --rm producer
	docker compose wait scorer
	docker compose logs scorer

inspect:
	docker compose run --rm --no-deps scorer python -m src.pipeline.inspect_output

test:
	docker compose run --rm --no-deps scorer python -m pytest -v

train:
	docker compose run --rm --no-deps -v "$(CURDIR)/artifacts:/app/artifacts" -v "$(CURDIR)/data:/app/data:ro" scorer python -m src.train

down:
	docker compose down -v --remove-orphans

clean: down
	rm -f output/scored_sessions.csv output/dead_letter.jsonl
