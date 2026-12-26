.PHONY: up down backfill update transform rebuild check oni gold analyze pipeline stream test dashboard lint typecheck

up:
	docker compose up -d --build

down:
	docker compose down

backfill:
	uv run copower backfill

# Everything after the first backfill: only what is new is downloaded and merged.
pipeline: update transform check oni gold analyze

update:
	uv run copower update

transform:
	uv run copower transform

rebuild:
	uv run copower transform --full

check:
	uv run copower check

oni:
	uv run copower oni

gold:
	uv run --extra dbt copower gold

analyze:
	uv run copower analyze

stream:
	docker compose --profile streaming up -d stream-consumer
	uv run --extra streaming copower replay --speed 3600

test:
	uv run --all-extras pytest

dashboard:
	uv run streamlit run app/dashboard.py

lint:
	uv run --extra dev ruff check .

typecheck:
	uv run --extra dev mypy src/
