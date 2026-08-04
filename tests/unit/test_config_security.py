import pytest
from pydantic import ValidationError

from agentflow.core.config import Settings

DATABASE_URL = "postgresql+asyncpg://agentflow:agentflow@localhost/agentflow"


def test_production_rejects_development_access_tokens() -> None:
    with pytest.raises(ValidationError, match="explicit non-development"):
        Settings(database_url=DATABASE_URL, app_env="production")


def test_production_accepts_explicit_access_tokens() -> None:
    settings = Settings(
        database_url=DATABASE_URL,
        app_env="production",
        api_access_token="production-api-secret",
        sse_access_token="production-sse-secret",
    )

    assert settings.app_env == "production"
