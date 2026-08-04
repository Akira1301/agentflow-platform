FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

COPY alembic.ini ./
COPY alembic ./alembic

FROM base AS test

RUN pip install --no-cache-dir ".[dev]"
COPY tests ./tests
COPY loadtests ./loadtests

CMD ["pytest"]

FROM base AS runtime

RUN addgroup --system agentflow && adduser --system --ingroup agentflow agentflow

USER agentflow

EXPOSE 8000

CMD ["uvicorn", "main:app", "--app-dir", "src", "--host", "0.0.0.0", "--port", "8000"]
