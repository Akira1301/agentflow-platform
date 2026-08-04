class ToolError(Exception):
    """Base error exposed by the tools module."""

    attempt_count: int = 0
    retryable = False


class ToolRegistrationError(ToolError):
    pass


class ToolAlreadyRegisteredError(ToolRegistrationError):
    pass


class ToolNotFoundError(ToolError):
    pass


class ToolInputValidationError(ToolError):
    pass


class ToolOutputValidationError(ToolError):
    pass


class ToolExecutionError(ToolError):
    pass


class ToolTransientError(ToolExecutionError):
    """An execution failure which may succeed when repeated."""

    retryable = True


class ToolTimeoutError(ToolTransientError):
    pass


class ToolRetryExhaustedError(ToolExecutionError):
    retryable = True


class ToolCircuitOpenError(ToolTransientError):
    pass


class ToolPersistenceError(ToolError):
    pass


class ReadonlySQLPolicyError(ToolExecutionError):
    pass


class ReadonlySQLResultTooLargeError(ToolExecutionError):
    pass


class ReadonlySQLConnectionNotFoundError(ToolExecutionError):
    pass
