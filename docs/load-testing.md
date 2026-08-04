# Нагрузочное тестирование

Набор использует k6 и отдельный OpenAI-compatible mock-сервис. Mock включается
только дополнительным Compose-файлом и не участвует в обычном запуске платформы.

## Подготовка

```bash
docker compose -f docker-compose.yml -f docker-compose.benchmark.yml up -d --build app worker outbox-publisher analytics-worker benchmark-llm redis prometheus
docker compose exec app alembic upgrade head
```

Эквивалентная команда запуска сервисов: `make benchmark-up`. Перед сравнением
запусков рекомендуется очистить volumes или зафиксировать объём уже существующих
данных. Не запускайте профиль против production-базы: benchmark создаёт временных
Agent, Run и KnowledgeBase.

## Основные сценарии

```bash
make benchmark-10
make benchmark-50
make benchmark-100
make benchmark-throughput
make benchmark-slow-llm
make benchmark-llm-error
make benchmark-tool-timeout
make benchmark-cancel
```

Первые три команды одновременно создают и ожидают завершения ровно 10, 50 и 100
workflow. `benchmark-throughput` в течение двух минут создаёт Run и сразу опрашивает
его статус. Параметры можно переопределять напрямую:

```bash
docker compose -f docker-compose.yml -f docker-compose.benchmark.yml run --rm \
  -e VUS=25 -e WORKFLOWS=250 -e MAX_DURATION=15m \
  k6 run --summary-export=/output/custom.json /scripts/workflows.js
```

JSON summaries сохраняются в `benchmark-output/`. Thresholds управляются через
`MAX_ERROR_RATE`, `MAX_WORKFLOW_ERROR_RATE`, `HTTP_P95_MS` и `HTTP_P99_MS`.

## Сценарии отказов

### Медленный LLM и ошибка LLM

`benchmark-slow-llm` использует модель `benchmark-slow`. Задержка задаётся до
запуска сервисов переменной `BENCHMARK_LLM_DELAY_SECONDS`. `benchmark-llm-error`
получает HTTP 503 от mock LLM; ожидаемый терминальный статус Run — `failed`.

### Timeout инструмента

`benchmark-tool-timeout` вызывает `execute_readonly_sql` с `pg_sleep(1)`, а
benchmark-профиль устанавливает statement timeout 100 ms. Разрешение `pg_sleep`
существует только в benchmark override и не меняет основной Compose-файл.

### Недоступный Qdrant

Сначала при доступном Qdrant создайте KnowledgeBase и сохраните его `id`, затем
остановите Qdrant. Пример для bash с установленным `jq`:

```bash
KNOWLEDGE_BASE_ID=$(curl -fsS -X POST http://localhost:8000/api/v1/knowledge-bases \
  -H 'Authorization: Bearer development-api-token' \
  -H 'Content-Type: application/json' \
  -d '{"name":"qdrant-outage-benchmark","embedding_model":"benchmark"}' | jq -r .id)
docker compose stop qdrant
make benchmark-qdrant-unavailable KNOWLEDGE_BASE_ID=$KNOWLEDGE_BASE_ID
docker compose start qdrant
```

k6 создаст Agent с единственным инструментом `search_knowledge` и передаст
подготовленный KnowledgeBase в workflow. Ожидаемый статус Run — `failed`.

### Перезапуск worker

Запустите длинный batch и во втором терминале перезапустите worker:

```bash
docker compose -f docker-compose.yml -f docker-compose.benchmark.yml run --rm \
  -e VUS=50 -e WORKFLOWS=50 -e BENCHMARK_MODEL=benchmark-restart \
  -e MAX_DURATION=15m k6 run --summary-export=/output/worker-restart.json \
  /scripts/workflows.js

docker compose restart worker
```

Перезапуск выполняется снаружи k6, чтобы контейнер генератора нагрузки не имел
доступа к Docker socket. Проверяйте отсутствие дубликатов шагов и завершение Run
после повторного получения Kafka-команды.

Для проверки восстановления именно после аварийной остановки вместо graceful
restart выполните во втором терминале:

```bash
docker compose kill worker
docker compose -f docker-compose.yml -f docker-compose.benchmark.yml up -d worker
```

### Повторная доставка Kafka

Создайте Run обычным запросом и сохраните его `id` и `agent_id`, затем отправьте
один и тот же `event_id` несколько раз:

```bash
docker compose -f docker-compose.yml -f docker-compose.benchmark.yml \
  run --rm benchmark-control python /loadtests/faults/publish_duplicate.py \
  --run-id <RUN_ID> --agent-id <AGENT_ID> --count 2
```

После обработки Run должен иметь один логический набор шагов. Redis-метрика
idempotency cache должна зарегистрировать cache hit для повторного `event_id`.

### Отмена Run

`make benchmark-cancel` создаёт Run с медленной моделью и отправляет cancel с
актуальной optimistic-lock версией. Ожидаемый статус — `cancelled`.

## Собираемые показатели

k6 summary содержит throughput (`http_reqs`, `iterations`), average latency,
p50/p95/p99 и error rate. Дополнительно записываются:

- `workflow_duration_ms` — полная длительность workflow от POST до terminal status;
- `platform_active_runs` — `agentflow_active_runs` из Prometheus;
- `platform_kafka_consumer_lag` — сумма lag по partitions;
- `platform_retry_count` — прирост `agentflow_retries_total` за `METRICS_WINDOW`;
- `platform_cache_hit_ratio` — доля Redis idempotency hits среди hit + miss за то
  же окно (по умолчанию 15 минут).

Cache hit ratio относится именно к Redis-хранилищу обработанных Kafka `event_id`,
а не к HTTP или LLM-кэшу. Если Prometheus ещё не получил ни одного hit/miss, k6 не
публикует значение: в отчёте укажите `N/A`, не ноль.

Остановить окружение:

```bash
make benchmark-down
```
