from uuid import UUID


class RunError(Exception):
    """Base error for expected run failures."""


class RunValidationError(RunError):
    pass


class RunNotFoundError(RunError):
    def __init__(self, run_id: UUID) -> None:
        super().__init__(f"Run {run_id} was not found")


class RunAgentNotFoundError(RunError):
    def __init__(self, agent_id: UUID) -> None:
        super().__init__(f"Agent {agent_id} was not found")


class RunAgentNotActiveError(RunError):
    def __init__(self, agent_id: UUID) -> None:
        super().__init__(f"Agent {agent_id} is not active")


class RunStatusTransitionError(RunError):
    pass


class RunStepStatusTransitionError(RunError):
    pass


class RunVersionConflictError(RunError):
    def __init__(self) -> None:
        super().__init__("Run version conflict")
