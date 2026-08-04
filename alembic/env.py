from asyncio import run
from logging.config import fileConfig

from alembic import context
from sqlalchemy import Connection, pool
from sqlalchemy.ext.asyncio import async_engine_from_config

from agentflow.agents.infrastructure.models import AgentModel  # noqa: F401
from agentflow.core.config import get_settings
from agentflow.infrastructure.database.base import Base
from agentflow.knowledge.infrastructure.models import (  # noqa: F401
    DocumentChunkModel,
    DocumentModel,
    KnowledgeBaseModel,
)
from agentflow.messaging.models import OutboxEventModel  # noqa: F401
from agentflow.runs.infrastructure.event_models import (  # noqa: F401
    RunStreamEventModel,
)
from agentflow.runs.infrastructure.models import RunModel, RunStepModel  # noqa: F401
from agentflow.tools.models import ToolCallModel  # noqa: F401

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

settings = get_settings()
config.set_main_option("sqlalchemy.url", str(settings.database_url).replace("%", "%%"))
target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    engine = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    try:
        async with engine.connect() as connection:
            await connection.run_sync(do_run_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run(run_async_migrations())
