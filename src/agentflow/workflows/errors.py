class WorkflowError(Exception):
    """Base error for workflow failures."""


class WorkflowMaxStepsExceededError(WorkflowError):
    pass


class WorkflowExecutionError(WorkflowError):
    pass


class WorkflowTimedOutError(WorkflowError):
    pass


class WorkflowNodeTimedOutError(WorkflowError):
    retryable = True


class WorkflowTokenBudgetExceededError(WorkflowError):
    retryable = False


class WorkflowUnsafeResumeError(WorkflowError):
    retryable = False


class WorkflowCancelledError(WorkflowError):
    retryable = False


class WorkflowStateError(WorkflowError):
    pass


class WorkflowToolNotAllowedError(WorkflowError):
    pass


class WorkflowToolCallLimitExceededError(WorkflowError):
    pass


class WorkflowClarificationRequiredError(WorkflowError):
    pass
