class WorkflowError(Exception):
    """Base error for workflow failures."""


class WorkflowMaxStepsExceededError(WorkflowError):
    pass


class WorkflowExecutionError(WorkflowError):
    pass


class WorkflowTimedOutError(WorkflowError):
    pass


class WorkflowStateError(WorkflowError):
    pass


class WorkflowToolNotAllowedError(WorkflowError):
    pass


class WorkflowToolCallLimitExceededError(WorkflowError):
    pass


class WorkflowClarificationRequiredError(WorkflowError):
    pass
