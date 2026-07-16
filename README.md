# AgentFlow Platform

Backend-платформа для создания и выполнения многошаговых AI-агентов. На текущем
этапе это HTTP-каркас модульного монолита с асинхронным PostgreSQL-слоем и
миграциями Alembic.

## Требования

- Python 3.12+
- Docker и Docker Compose

## Запуск через Docker Compose

```bash
docker compose up --build -d
docker compose exec app alembic upgrade head
```

API доступен на `http://localhost:8000`, Swagger UI — на
`http://localhost:8000/docs`.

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
docker compose up postgres -d
alembic upgrade head
uvicorn main:app --app-dir src --reload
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
docker compose up postgres -d
docker compose exec postgres createdb -U agentflow agentflow_test
```

Задайте URL и запустите тест:

```bash
# Linux/macOS
AGENTFLOW_TEST_DATABASE_URL=postgresql+asyncpg://agentflow:agentflow@localhost:5432/agentflow_test?ssl=disable pytest -m integration

# PowerShell
$env:AGENTFLOW_TEST_DATABASE_URL="postgresql+asyncpg://agentflow:agentflow@localhost:5432/agentflow_test?ssl=disable"
pytest -m integration
```

Без `AGENTFLOW_TEST_DATABASE_URL` integration test корректно пропускается.

Тот же тест можно полностью изолированно выполнить в Docker, без подключения к
проброшенному порту PostgreSQL с хоста:

```bash
make test-integration-docker
# или: docker compose run --rm integration-tests
```

## Запуски агентов

Run можно создать только для существующего Agent в статусе `active`. Создание
пока только сохраняет запись со статусом `queued`: Kafka, worker и выполнение
workflow в этом модуле не используются. Значение `max_steps` копируется из
конфигурации Agent на момент создания запуска.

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

Пока workflow вызывается напрямую, без Kafka:

```python
service = WorkflowExecutionService(
    llm_provider=provider,
    persistence=SqlAlchemyWorkflowPersistence(database.session_factory),
    tool_registry=tool_registry,
)
answer = await service.execute(run_id)
```

Собранный сервис также доступен в composition root как
`app.state.workflow_service`. Для запуска Run должен находиться в `queued`, а
связанный Agent — в `active`.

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
  "description": "Searches internal documentation",
  "system_prompt": "Answer with sources",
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
