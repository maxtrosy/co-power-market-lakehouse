.PHONY: up down backfill stream transform analyze test dashboard lint typecheck

up:
	docker compose up -d --build

down:
	docker compose down

backfill:
	uv run copower backfill

stream:
	docker compose --profile streaming up -d stream-consumer
	uv run copower replay --speed 3600

transform:
	uv run copower transform

analyze:
	uv run copower analyze

test:
	uv run pytest

dashboard:
	uv run streamlit run app/dashboard.py

lint:
	uv run ruff check .

typecheck:
	uv run mypy src/
