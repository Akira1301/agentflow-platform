class AnalyticsError(Exception):
    """Base class for analytics failures."""


class AnalyticsStoreError(AnalyticsError):
    """ClickHouse operation failed."""
