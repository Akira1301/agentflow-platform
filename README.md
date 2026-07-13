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
