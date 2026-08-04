from agentflow.analytics.ports import AnalyticsStore


class AnalyticsService:
    def __init__(self, store: AnalyticsStore) -> None:
        self._store = store

    async def overview(self) -> dict[str, float | int]:
        return await self._store.overview()

    async def llm_usage(self) -> list[dict[str, object]]:
        return await self._store.token_usage_by_model()

    async def tool_errors(self) -> list[dict[str, object]]:
        return await self._store.tool_error_rates()
