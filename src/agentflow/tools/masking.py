from collections.abc import Mapping
from typing import Any

MASK = "***"
DEFAULT_SENSITIVE_FIELDS = frozenset(
    {
        "api_key",
        "authorization",
        "access_token",
        "refresh_token",
        "password",
        "secret",
        "token",
    }
)


def mask_sensitive_data(
    value: Any, sensitive_fields: frozenset[str] = DEFAULT_SENSITIVE_FIELDS
) -> Any:
    normalized_fields = {field.casefold() for field in sensitive_fields}
    if isinstance(value, Mapping):
        return {
            str(key): (
                MASK
                if str(key).casefold() in normalized_fields
                else mask_sensitive_data(item, sensitive_fields)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [mask_sensitive_data(item, sensitive_fields) for item in value]
    if isinstance(value, tuple):
        return tuple(mask_sensitive_data(item, sensitive_fields) for item in value)
    return value
