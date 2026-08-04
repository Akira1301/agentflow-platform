# AgentFlow Platform

Для обращения к бизнес-методам API требуется заголовок
`Authorization: Bearer <token>`. Токен задаётся через
`AGENTFLOW_API_ACCESS_TOKEN`; endpoints `/health`, `/ready` и `/metrics` остаются
публичными.

Надёжность выполнения workflow обеспечивают общий бюджет времени Run, timeout
отдельных узлов, ограниченные повторы с exponential backoff и jitter, circuit
breaker для LLM и инструментов, лимиты шагов и вызовов инструментов, а также общий
бюджет токенов. Worker находит зависшие Run в статусе `running` и повторно создаёт
команды восстановления через transactional outbox. После перезапуска результаты
завершённых шагов из `RunStep.output` используются как checkpoints, а незавершённый
неидемпотентный вызов инструмента не запускается повторно. При остановке worker
ожидает завершения обработки в пределах настроенного grace period и возвращает
незавершённое Kafka-сообщение для повторной доставки.

Backend-платформа для создания и выполнения многошаговых AI-агентов. На текущем
этапе API работает как модульный монолит, а LangGraph workflow выполняются
отдельным worker через Kafka. Состояние запусков хранится в PostgreSQL.

## Требования

- Python 3.12+
- Docker и Docker Compose

## Запуск через Docker Compose

```bash
docker compose up --build -d
docker compose exec app alembic upgrade head
```

API доступен на `http://localhost:8000`, Swagger UI — на
`http://localhost:8000/docs`. Compose также запускает `worker`, `outbox-publisher`,
`analytics-worker`, Kafka, PostgreSQL, Redis, Qdrant и ClickHouse.

- `GET /health` — процесс приложения работает;
- `GET /ready` — приложение может выполнить запрос к PostgreSQL.

Остановка контейнеров:

```bash
docker compose down
```

## Локальный запуск

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
python -m pip install -e ".[dev]"
copy .env.example .env  # Linux/macOS: cp .env.example .env
docker compose up postgres qdrant kafka redis clickhouse -d
alembic upgrade head
uvicorn main:app --app-dir src --reload
# В отдельном терминале:
python -m agentflow.worker
# И ещё в одном терминале:
python -m agentflow.outbox_publisher
# И ещё в одном терминале:
python -m agentflow.analytics_worker
```

Все настройки читаются из переменных окружения с префиксом `AGENTFLOW_`.
Подключение приложения задается через `AGENTFLOW_DATABASE_URL`.

## PostgreSQL и транзакции

`Database` создает один async engine и фабрику `async_sessionmaker`. FastAPI
dependency `get_session` создает отдельную `AsyncSession` для каждого запроса и
гарантированно закрывает ее после ответа. Dependency не вызывает `commit`.

Транзакцией должен управлять application service или unit of work:

```python
async def execute_use_case(session: AsyncSession) -> None:
    async with session.begin():
        # repository calls
        ...
```

SQLAlchemy-модели наследуются от `Base` из
`agentflow.infrastructure.database.base`. API-контракты описываются отдельными
Pydantic-схемами и не должны использовать ORM-модели напрямую.

## Миграции

Применить все миграции:

```bash
make migrate
# или: alembic upgrade head
```

Создать миграцию после изменения ORM-моделей:

```bash
make migration message="create agents table"
# или: alembic revision --autogenerate -m "create agents table"
```

Откатить последнюю миграцию и посмотреть текущую ревизию:

```bash
make downgrade
make db-current
```

В Docker команды можно выполнять так:

```bash
docker compose exec app alembic upgrade head
docker compose exec app alembic current
```

## Тесты

Быстрые тесты не требуют запущенной базы:

```bash
pytest -m "not integration"
ruff check .
ruff format --check .
```

Integration test выполняет реальный `SELECT 1` через engine и через сессию.
При первом создании PostgreSQL volume Compose автоматически создает базу
`agentflow_test`. Если volume существовал раньше, создайте ее один раз:

```bash
docker compose up -d postgres qdrant kafka
docker compose exec postgres createdb -U agentflow agentflow_test
```

Задайте URL и запустите тест:

```bash
# Linux/macOS
AGENTFLOW_TEST_DATABASE_URL=postgresql+asyncpg://agentflow:agentflow@localhost:5432/agentflow_test?ssl=disable AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS=localhost:9092 pytest -m integration

# PowerShell
$env:AGENTFLOW_TEST_DATABASE_URL="postgresql+asyncpg://agentflow:agentflow@localhost:5432/agentflow_test?ssl=disable"
$env:AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
pytest -m integration
```

Без URL соответствующей инфраструктуры PostgreSQL/Kafka integration-тесты
корректно пропускаются.

Тот же тест можно полностью изолированно выполнить в Docker, без подключения к
проброшенному порту PostgreSQL с хоста:

```bash
make test-integration-docker
# или: docker compose run --rm integration-tests
```

## Запуски агентов

Run можно создать только для существующего Agent в статусе `active`. Создание
сохраняет запись со статусом `queued` и публикует команду
`agent.run.requested`. Значение `max_steps` копируется из конфигурации Agent на
момент создания запуска.

Endpoints:

- `POST /api/v1/runs` — создать queued-запуск;
- `GET /api/v1/runs/{id}` — получить состояние запуска;
- `GET /api/v1/runs/{id}/steps` — получить шаги по sequence number;
- `POST /api/v1/runs/{id}/cancel` — отменить незавершенный запуск.

Пример создания:

```json
{
  "agent_id": "b3ea2a43-d73b-42bb-9331-e0d8d65c926c",
  "input": {
    "question": "Summarize this document"
  }
}
```

Отмена использует optimistic locking:

```json
{
  "version": 1
}
```

Допустимые состояния Run: `queued`, `running`, `waiting_for_tool`,
`waiting_for_user`, `completed`, `failed`, `cancelled`, `timed_out`. Терминальные
состояния изменять нельзя. RunStep имеет отдельный жизненный цикл `pending` →
`running` → `completed|failed` и уникальные в пределах Run sequence number и
idempotency key.

## Kafka и worker

API не выполняет LangGraph workflow внутри HTTP-запроса. Создание Run и команды
`agent.run.requested` происходит одной транзакцией PostgreSQL: команда сначала
попадает в `outbox_events`. Отдельный процесс `agentflow.outbox_publisher`
публикует её в Kafka, а `agentflow.worker`:

1. читает `agent.run.requested`;
2. переводит Run из `queued` в `running`;
3. сохраняет `agent.run.started` в transactional outbox;
4. выполняет существующий `WorkflowExecutionService`;
5. сохраняет итоговый статус и соответствующее событие outbox одной транзакцией.

Publisher выбирает готовые записи короткими пачками через `FOR UPDATE SKIP LOCKED`,
поэтому несколько экземпляров не забирают одну запись одновременно. После успешной
отправки запись получает статус `published`; ошибка увеличивает `retry_count` и
откладывает следующую попытку с exponential backoff. Записи `processing` со старым
`locked_at` автоматически возвращаются в обработку.

Публикация имеет семантику at-least-once: сбой между отправкой в Kafka и отметкой
`published` может дать повторную доставку. `outbox_events.id` используется как
стабильный `event_id`, чтобы consumers могли дедуплицировать событие. Прямого dual
write между PostgreSQL и Kafka в API и workflow нет.

События завершения имеют типы `agent.run.completed`, `agent.run.failed`,
`agent.run.timed_out`, `agent.run.cancelled` и `agent.run.waiting_for_user`.
Каждое сообщение содержит `schema_version`, `event_id`, `correlation_id`,
`causation_id`, время и типизированный payload.

Consumer работает с `enable_auto_commit=false`. Offset подтверждается вручную
только после безопасного завершения обработки или успешной публикации
необрабатываемого сообщения в `agent.run.requested.dlq`. Повторная доставка Run
в терминальном статусе не запускает workflow заново; итоговое событие безопасно
публикуется повторно. Run в `running` может продолжить обработку после рестарта
worker.

Основные настройки:

```env
AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
AGENTFLOW_KAFKA_CLIENT_ID=agentflow-api
AGENTFLOW_KAFKA_CONSUMER_GROUP=agentflow-worker
AGENTFLOW_KAFKA_RUN_REQUESTED_TOPIC=agent.run.requested
AGENTFLOW_KAFKA_RUN_EVENTS_TOPIC=agent.run.events
AGENTFLOW_KAFKA_DEAD_LETTER_TOPIC=agent.run.requested.dlq
AGENTFLOW_KAFKA_MAX_POLL_INTERVAL_SECONDS=3700
AGENTFLOW_OUTBOX_BATCH_SIZE=100
AGENTFLOW_OUTBOX_POLL_INTERVAL_SECONDS=1
AGENTFLOW_OUTBOX_RETRY_BASE_DELAY_SECONDS=1
AGENTFLOW_OUTBOX_RETRY_MAX_DELAY_SECONDS=300
AGENTFLOW_OUTBOX_LOCK_TIMEOUT_SECONDS=300
```

Полезные команды:

```bash
make worker
make logs-worker
make outbox-publisher
make logs-outbox
make kafka-topics
```

## Redis coordination

Redis используется только как временный координационный слой для worker:

- lock по `run_id` создаётся с owner token и TTL;
- Lua-операции продлевают и освобождают lock только при совпадении owner token;
- heartbeat продлевает lock во время длительного workflow;
- обработанные Kafka `event_id` сохраняются с TTL для дедупликации;
- cancel endpoint устанавливает короткоживущий cancellation flag после фиксации
  статуса в PostgreSQL.

Полное состояние workflow в Redis не хранится. PostgreSQL остаётся источником истины.
При временной недоступности Redis отмена всё равно сохраняется в PostgreSQL, а worker
продолжает работу с PostgreSQL safeguards и пишет предупреждение в лог.

```env
AGENTFLOW_REDIS_URL=redis://localhost:6379/0
AGENTFLOW_REDIS_RUN_LOCK_TTL_SECONDS=30
AGENTFLOW_REDIS_LOCK_HEARTBEAT_SECONDS=10
AGENTFLOW_REDIS_IDEMPOTENCY_TTL_SECONDS=604800
AGENTFLOW_REDIS_CANCELLATION_TTL_SECONDS=86400
```

```bash
make logs-redis
make redis-cli
```

## ClickHouse analytics

События LLM-вызовов, инструментов, завершения и ошибки Run, а также завершения
workflow steps поступают через Kafka в отдельный `analytics-worker`. Consumer собирает
batch, повторяет временно неуспешные вставки с exponential backoff и только после
успешной записи вручную подтверждает Kafka offsets.

Таблицы `llm_calls`, `tool_calls`, `run_events` и `workflow_step_events` используют
`ReplacingMergeTree` с ключом `event_id`. Запросы читают их через `FINAL`, поэтому
повторная доставка одного Kafka-события не меняет агрегаты.

Endpoints:

- `GET /api/v1/analytics/overview` — success rate, средняя и p95 длительность,
  среднее количество шагов;
- `GET /api/v1/analytics/llm` — token usage и estimated cost по моделям;
- `GET /api/v1/analytics/tools` — количество и процент ошибок инструментов.

```env
AGENTFLOW_CLICKHOUSE_URL=http://localhost:8123
AGENTFLOW_CLICKHOUSE_DATABASE=agentflow_analytics
AGENTFLOW_CLICKHOUSE_USERNAME=agentflow
AGENTFLOW_CLICKHOUSE_PASSWORD=agentflow
AGENTFLOW_KAFKA_ANALYTICS_TOPIC=agent.analytics.events
AGENTFLOW_ANALYTICS_BATCH_SIZE=100
AGENTFLOW_ANALYTICS_BATCH_WAIT_SECONDS=1
AGENTFLOW_ANALYTICS_MAX_RETRIES=3
AGENTFLOW_ANALYTICS_INPUT_COST_PER_MILLION_TOKENS=0
AGENTFLOW_ANALYTICS_OUTPUT_COST_PER_MILLION_TOKENS=0
```

Стоимость токенов задаётся для используемого тарифа через две последние переменные.
При нулевых значениях события сохраняются с `estimated_cost=0`.

```bash
make analytics-worker
make logs-analytics
make logs-clickhouse
```

## LLM providers

Модуль `agentflow.llm` предоставляет независимый от SDK protocol с обычным и
structured completion. Ответ содержит usage (`prompt_tokens`,
`completion_tokens`, `total_tokens`) и полную длительность запроса с retry.

Доступны два provider:

- `mock` — очередь заранее заданных ответов или исключений для тестов;
- `openai_compatible` — async HTTP API `/chat/completions`.

Настройки:

```env
AGENTFLOW_LLM_PROVIDER=openai_compatible
AGENTFLOW_LLM_BASE_URL=https://api.openai.com/v1
AGENTFLOW_LLM_API_KEY=replace-me
AGENTFLOW_LLM_DEFAULT_MODEL=gpt-4o-mini
AGENTFLOW_LLM_TIMEOUT_SECONDS=30
AGENTFLOW_LLM_MAX_RETRIES=2
AGENTFLOW_LLM_RETRY_BASE_DELAY_SECONDS=0.25
```

API key хранится как `SecretStr`, не включается в логи или сообщения ошибок и
передается provider только через Authorization header. Retry ограничен и
применяется только к timeout/transport errors, HTTP 408, 409, 429 и временным 5xx.

Пример использования через абстракцию:

```python
request = CompletionRequest(
    messages=(LLMMessage(role=MessageRole.USER, content="Hello"),)
)
response = await provider.complete(request)
```

Structured output принимает Pydantic-модель как тип результата и отправляет ее
JSON Schema OpenAI-compatible endpoint. LangGraph на этом этапе не подключен.

## Первый LangGraph workflow

Workflow поддерживает циклический выбор действий и вызов инструментов:

```text
START → load_context → plan → select_action
      → execute_tool → evaluate_result → select_action
      → generate_final_answer → validate_answer → END
```

`plan`, `select_action` и `generate_final_answer` используют structured output
через общий `LLMProvider`. `select_action` возвращает `call_tool`, `finish`,
`ask_for_clarification` или `fail`. Модели передаются описания и JSON Schema
только тех инструментов, которые перечислены в `Agent.tool_names` и присутствуют
в `ToolRegistry`.

Каждый узел оборачивается в persisted-node wrapper, который:

1. проверяет `current_step < max_steps`;
2. создает и запускает `RunStep`;
3. вызывает независимо тестируемый узел;
4. сохраняет output либо помечает шаг как failed;
5. атомарно увеличивает `Run.current_step` после успешного шага.

Workflow state содержит только сериализуемые данные и доменные типы. SQLAlchemy
session в state не передается: persistence adapter открывает короткую сессию для
каждой операции. Общий timeout берется из `Agent.timeout_seconds` и охватывает
весь граф. Успех переводит Run в `completed`, ошибка — в `failed`, превышение
deadline — в `timed_out`.

Каждый фактический вызов инструмента проходит через `ToolRegistry` и сохраняется
как `ToolCall`. Количество вызовов и шагов ограничено, поэтому цикл не может быть
бесконечным. Результат инструмента перед добавлением в messages обрезается до
`AGENTFLOW_WORKFLOW_TOOL_RESULT_MAX_CHARS`. Общий лимит вызовов задается через
`AGENTFLOW_WORKFLOW_MAX_TOOL_CALLS`.

Для unit/integration-тестов возможность прямого вызова сохранена:

```python
service = WorkflowExecutionService(
    llm_provider=provider,
    persistence=SqlAlchemyWorkflowPersistence(database.session_factory),
    tool_registry=tool_registry,
)
answer = await service.execute(run_id)
```

Собранный сервис также доступен в composition root как
`app.state.workflow_service`. В штатном API-потоке его вызывает только worker.
Для прямого запуска Run должен находиться в `queued`, а связанный Agent — в
`active`.

## Базы знаний

CRUD баз знаний доступен по `/api/v1/knowledge-bases`. TXT и Markdown документы
загружаются через multipart endpoint
`POST /api/v1/knowledge-bases/{id}/documents`. Текст синхронно разбивается на
перекрывающиеся chunks, embeddings создаются через выбранный provider, а vectors
индексируются в отдельной Qdrant collection для каждой базы знаний. PostgreSQL
остаётся источником истины для документов и chunks.

Checksum рассчитывается через SHA-256. Повторная загрузка одинакового содержимого
в одну базу знаний возвращает HTTP 409. Размер chunk, overlap и максимальный размер
файла задаются переменными:

```env
AGENTFLOW_KNOWLEDGE_CHUNK_SIZE=1000
AGENTFLOW_KNOWLEDGE_CHUNK_OVERLAP=200
AGENTFLOW_KNOWLEDGE_MAX_UPLOAD_BYTES=5242880
```

Статусы документа: `uploaded`, `processing`, `ready`, `failed`. Получить список
chunks можно через `GET /api/v1/knowledge-bases/{id}/documents/{document_id}/chunks`.
Повторная индексация выполняется через `POST .../{document_id}/reindex` и
идемпотентна: point ID равен стабильному `chunk_id`, поэтому Qdrant upsert не
создаёт дублей. `DELETE .../{document_id}` сначала удаляет vectors по
`document_id`, затем запись PostgreSQL.

Поиск выполняется назначаемым агенту инструментом `search_knowledge`. Он
поддерживает metadata filters, `top_k` и минимальный `score_threshold`, а каждый
результат содержит `document_id`, `chunk_id` и citation. Итоговый structured
ответ агента также содержит список `citations`.

```env
AGENTFLOW_EMBEDDING_PROVIDER=mock
AGENTFLOW_EMBEDDING_BASE_URL=https://api.openai.com/v1
AGENTFLOW_EMBEDDING_API_KEY=
AGENTFLOW_EMBEDDING_DIMENSIONS=32
AGENTFLOW_QDRANT_URL=http://localhost:6333
```

Для OpenAI-compatible embeddings задайте provider `openai_compatible`, API key,
реальный model в `KnowledgeBase.embedding_model` и соответствующую размерность
vectors. Локальный mock provider не выполняет сетевых запросов.

## Безопасные read-only SQL-запросы

Встроенный инструмент `execute_readonly_sql` принимает `connection_alias`, один
PostgreSQL `SELECT` и `max_rows`. Инструмент регистрируется в API и worker, но агент
сможет вызвать его только после явного назначения имени инструмента в `tool_names`.

SQL разбирается `sqlglot` в PostgreSQL AST. Проверка отклоняет несколько statements,
DML/DDL, data-modifying CTE, `SELECT INTO`, locks, команды и обращение к таблицам вне
allowlist. Все реальные таблицы должны быть schema-qualified. Запрос дополнительно
выполняется внутри `SET TRANSACTION READ ONLY`, под Compose-пользователем
`agentflow_readonly`, со statement timeout и внешним timeout ToolRegistry.

Конфигурация aliases задаётся JSON-объектом:

```env
AGENTFLOW_READONLY_SQL_CONNECTIONS={"main":{"database_url":"postgresql+asyncpg://agentflow_readonly:change-me@localhost:5432/agentflow?ssl=disable","allowed_schemas":["public"],"allowed_tables":["public.agents","public.runs"],"allowed_functions":["avg","count","date_trunc","max","min","sum"],"sensitive_columns":["password","secret","token","system_prompt"]}}
AGENTFLOW_READONLY_SQL_STATEMENT_TIMEOUT_SECONDS=5
AGENTFLOW_READONLY_SQL_MAX_ROWS=200
AGENTFLOW_READONLY_SQL_MAX_RESULT_BYTES=262144
```

Лимит строк применяется поверх пользовательского `max_rows`; превышение определяется
запросом одной дополнительной строки и отражается в `truncated`. Перед возвратом
маскируются чувствительные колонки и вложенные поля. Слишком большой JSON-результат
отклоняется целиком. Audit log содержит alias, SHA-256 fingerprint запроса, таблицы,
статус, длительность и количество строк, но не SQL и не значения результата. В
обычных ToolCall-логах и persistence поле `query` также заменяется на `***`.

## Поток событий Run (SSE)

Endpoint `GET /api/v1/runs/{run_id}/stream` передаёт сохранённые события выполнения
в формате Server-Sent Events. Доступ защищён общим Bearer-токеном; поскольку в
проекте пока нет пользователей и ownership-модели, токен авторизует доверенного
клиента платформы, а endpoint дополнительно проверяет существование Run.

```bash
curl -N \
  -H "Authorization: Bearer development-sse-token" \
  http://localhost:8000/api/v1/runs/00000000-0000-0000-0000-000000000000/stream
```

При переподключении клиент передаёт ID последнего полученного события:

```bash
curl -N \
  -H "Authorization: Bearer development-sse-token" \
  -H "Last-Event-ID: 42" \
  http://localhost:8000/api/v1/runs/00000000-0000-0000-0000-000000000000/stream
```

События сохраняются в PostgreSQL и читаются асинхронно небольшими batch. Поток
посылает heartbeat-комментарии, закрывается после terminal event или отключения
клиента и ограничивает число одновременных соединений на экземпляр API. В SSE не
попадают prompts, messages, входные данные шагов, rationale, chain-of-thought и
тексты внутренних ошибок. Результаты tools уже проходят существующее маскирование.

Настройки:

```env
AGENTFLOW_SSE_ACCESS_TOKEN=change-me
AGENTFLOW_SSE_MAX_CONNECTIONS=100
AGENTFLOW_SSE_HEARTBEAT_SECONDS=15
AGENTFLOW_SSE_POLL_INTERVAL_SECONDS=0.5
AGENTFLOW_SSE_BATCH_SIZE=100
```

Перед запуском обновите схему:

```bash
make migrate
```

## Observability

API публикует Prometheus metrics на `GET /metrics`. Worker-процессы поднимают
внутренние endpoints, которые автоматически собирает Compose Prometheus:

- API — `app:8000/metrics`;
- workflow worker — `worker:9001/metrics`;
- outbox publisher — `outbox-publisher:9002/metrics`;
- analytics worker — `analytics-worker:9003/metrics`.

Собираются HTTP count/duration, active/completed/failed runs, run duration,
LLM/tool duration и errors, token usage, Kafka consumer lag и количество pending
outbox events. Labels содержат только ограниченные значения вроде route template,
HTTP method, model, tool и Kafka topic. `run_id`, `agent_id`, `user_id` в labels не
используются.

OpenTelemetry spans создаются для API request, Kafka consume, workflow, graph node,
LLM call и tool call. В span attributes не записываются prompts, сообщения,
параметры и результаты инструментов, API keys и идентификаторы пользователей или
запусков. JSON-логи содержат `correlation_id` и активный `trace_id`.

После `docker compose up --build -d` доступны:

- Prometheus: `http://localhost:9090`;
- Grafana: `http://localhost:3000` (`admin` / `admin` по умолчанию);
- OTLP HTTP: `http://localhost:4318`.

Grafana автоматически получает Prometheus и Tempo datasources и dashboard
`AgentFlow Overview`.

```env
AGENTFLOW_OTEL_ENABLED=true
AGENTFLOW_OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318/v1/traces
AGENTFLOW_METRICS_PORT=9001
GF_SECURITY_ADMIN_USER=admin
GF_SECURITY_ADMIN_PASSWORD=admin
```

```bash
make logs-prometheus
make logs-grafana
```

## HTTP-инфраструктура

Каждый ответ содержит `X-Correlation-ID`. Валидный UUID из запроса сохраняется,
иначе создается новый. Ошибки возвращаются в едином объекте `error` с кодом,
сообщением и correlation ID.

## Управление агентами

Модуль `agents` разделен на domain, application, infrastructure и API. Доменная
сущность не зависит от FastAPI, Pydantic или SQLAlchemy. ORM-модель используется
только persistence-слоем, а HTTP-контракты описаны отдельными Pydantic-схемами.

Доступные endpoints:

- `POST /agents` — создать draft-агента;
- `GET /agents/{id}` — получить агента;
- `GET /agents?offset=0&limit=20&status=draft` — список, пагинация и фильтр;
- `PATCH /agents/{id}` — изменить конфигурацию;
- `DELETE /agents/{id}?version=1` — удалить неактивного агента;
- `POST /agents/{id}/activate` — активировать;
- `POST /agents/{id}/deactivate` — деактивировать.

Во все изменяющие запросы передается ожидаемая версия. Для `PATCH`, `activate` и
`deactivate` она находится в JSON-поле `version`, для `DELETE` — в query string.
После успешного изменения версия увеличивается. Если запись уже была изменена,
API возвращает HTTP 409 с кодом `version_conflict`.

Пример создания:

```json
{
  "name": "Research agent",
  "description": "Ищет информацию во внутренней документации",
  "system_prompt": "Отвечай на вопрос и указывай источники",
  "model": "gpt-4o-mini",
  "temperature": 0.4,
  "max_steps": 10,
  "timeout_seconds": 120
}
```

Пример обновления:

```json
{
  "version": 1,
  "temperature": 0.2,
  "max_steps": 15
}
```

## Структура

```text
alembic/                   # окружение и версии миграций
docker/postgres/init/      # создание тестовой БД
src/
├── main.py
└── agentflow/
    ├── api/               # HTTP-роуты, схемы и dependencies
    ├── core/              # конфигурация, логирование и middleware
    ├── infrastructure/    # PostgreSQL engine, sessions и Base
    └── services/          # прикладные сервисы
tests/
└── integration/           # тесты с реальной инфраструктурой
```

## Нагрузочные тесты

В `loadtests/` находится набор k6-сценариев для создания и polling Run,
параллельного выполнения 10/50/100 workflow, cancellation и контролируемых отказов
LLM, tools, Kafka, worker и Qdrant. Отдельный Compose override запускает
детерминированный OpenAI-compatible mock LLM и не используется обычным окружением.

```bash
make benchmark-up
docker compose exec app alembic upgrade head
make benchmark-10
make benchmark-50
make benchmark-100
```

Подробные команды и описание метрик находятся в
[`docs/load-testing.md`](docs/load-testing.md). Результаты сохраняются локально в
`benchmark-output/`; для оформления используйте пустой шаблон
[`docs/benchmark-results.md`](docs/benchmark-results.md).
