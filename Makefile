.PHONY: install run worker outbox-publisher analytics-worker test test-integration test-integration-docker lint format pre-commit up down logs-worker logs-outbox logs-redis logs-analytics logs-clickhouse logs-prometheus logs-grafana kafka-topics redis-cli migrate migration downgrade db-current benchmark-up benchmark-down benchmark-10 benchmark-50 benchmark-100 benchmark-throughput benchmark-slow-llm benchmark-llm-error benchmark-tool-timeout benchmark-qdrant-unavailable benchmark-cancel

BENCHMARK_COMPOSE = docker compose -f docker-compose.yml -f docker-compose.benchmark.yml

install:
	python -m pip install -e ".[dev]"

run:
	uvicorn main:app --app-dir src --reload

worker:
	python -m agentflow.worker

outbox-publisher:
	python -m agentflow.outbox_publisher

analytics-worker:
	python -m agentflow.analytics_worker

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

logs-worker:
	docker compose logs -f worker

logs-outbox:
	docker compose logs -f outbox-publisher

logs-redis:
	docker compose logs -f redis

logs-analytics:
	docker compose logs -f analytics-worker

logs-clickhouse:
	docker compose logs -f clickhouse

logs-prometheus:
	docker compose logs -f prometheus

logs-grafana:
	docker compose logs -f grafana

redis-cli:
	docker compose exec redis redis-cli

kafka-topics:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

migrate:
	alembic upgrade head

migration:
	alembic revision --autogenerate -m "$(message)"

downgrade:
	alembic downgrade -1

db-current:
	alembic current

benchmark-up:
	$(BENCHMARK_COMPOSE) up -d --build app worker outbox-publisher analytics-worker benchmark-llm redis prometheus

benchmark-down:
	$(BENCHMARK_COMPOSE) down

benchmark-10:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=10 -e WORKFLOWS=10 k6 run --summary-export=/output/workflows-10.json /scripts/workflows.js

benchmark-50:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=50 -e WORKFLOWS=50 k6 run --summary-export=/output/workflows-50.json /scripts/workflows.js

benchmark-100:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=100 -e WORKFLOWS=100 k6 run --summary-export=/output/workflows-100.json /scripts/workflows.js

benchmark-throughput:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=50 -e DURATION=2m k6 run --summary-export=/output/api-throughput.json /scripts/api-throughput.js

benchmark-slow-llm:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=10 -e WORKFLOWS=10 -e BENCHMARK_MODEL=benchmark-slow k6 run --summary-export=/output/slow-llm.json /scripts/workflows.js

benchmark-llm-error:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=10 -e WORKFLOWS=10 -e BENCHMARK_MODEL=benchmark-error -e EXPECTED_STATUS=failed k6 run --summary-export=/output/llm-error.json /scripts/workflows.js

benchmark-tool-timeout:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=10 -e WORKFLOWS=10 -e BENCHMARK_MODEL=benchmark-tool-timeout -e EXPECTED_STATUS=failed k6 run --summary-export=/output/tool-timeout.json /scripts/workflows.js

benchmark-qdrant-unavailable:
	$(BENCHMARK_COMPOSE) run --rm --no-deps -e VUS=10 -e WORKFLOWS=10 -e BENCHMARK_MODEL=benchmark-qdrant -e KNOWLEDGE_BASE_ID=$(KNOWLEDGE_BASE_ID) -e EXPECTED_STATUS=failed k6 run --summary-export=/output/qdrant-unavailable.json /scripts/workflows.js

benchmark-cancel:
	$(BENCHMARK_COMPOSE) run --rm -e VUS=10 -e WORKFLOWS=10 -e BENCHMARK_MODEL=benchmark-slow -e CANCEL_RUNS=true -e EXPECTED_STATUS=cancelled k6 run --summary-export=/output/cancel.json /scripts/workflows.js
