from uuid import UUID


class AgentError(Exception):
    """Base error for expected agent failures."""


class AgentValidationError(AgentError):
    pass


class AgentNotFoundError(AgentError):
    def __init__(self, agent_id: UUID) -> None:
        super().__init__(f"Agent {agent_id} was not found")


class AgentStatusTransitionError(AgentError):
    pass


class ActiveAgentDeletionError(AgentError):
    def __init__(self) -> None:
        super().__init__("Active agent cannot be deleted")


class AgentVersionConflictError(AgentError):
    def __init__(self) -> None:
        super().__init__("Agent version conflict")
