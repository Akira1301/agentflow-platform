.PHONY: install run test test-integration test-integration-docker lint format pre-commit up down migrate migration downgrade db-current

install:
	python -m pip install -e ".[dev]"

run:
	uvicorn main:app --app-dir src --reload

test:
	pytest

test-integration:
	pytest -m integration

test-integration-docker:
	docker compose run --rm integration-tests

lint:
	ruff check .
	ruff format --check .

format:
	ruff check . --fix
	ruff format .

pre-commit:
	pre-commit run --all-files

up:
	docker compose up --build

down:
	docker compose down

migrate:
	alembic upgrade head

migration:
	alembic revision --autogenerate -m "$(message)"

downgrade:
	alembic downgrade -1

db-current:
	alembic current
