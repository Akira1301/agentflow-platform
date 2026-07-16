import pytest

from agentflow.agents.domain.entity import Agent, AgentStatus
from agentflow.agents.domain.errors import (
    AgentStatusTransitionError,
    AgentValidationError,
)


def create_agent(**overrides: object) -> Agent:
    values = {
        "name": "Support agent",
        "description": "Answers support questions",
        "system_prompt": "Be helpful",
        "model": "gpt-4o-mini",
        "temperature": 0.7,
        "max_steps": 10,
        "timeout_seconds": 300,
    }
    values.update(overrides)
    return Agent.create(**values)  # type: ignore[arg-type]


def test_agent_is_created_as_draft() -> None:
    agent = create_agent(name="  Support agent  ")

    assert agent.name == "Support agent"
    assert agent.status is AgentStatus.DRAFT
    assert agent.version == 1


@pytest.mark.parametrize("name", ["", "   "])
def test_agent_rejects_blank_name(name: str) -> None:
    with pytest.raises(AgentValidationError):
        create_agent(name=name)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("temperature", -0.1),
        ("temperature", 2.1),
        ("max_steps", 0),
        ("max_steps", 51),
        ("timeout_seconds", 4),
        ("timeout_seconds", 3601),
    ],
)
def test_agent_rejects_values_outside_limits(field: str, value: float) -> None:
    with pytest.raises(AgentValidationError):
        create_agent(**{field: value})


def test_agent_can_activate_deactivate_and_reactivate() -> None:
    agent = create_agent()

    agent.activate()
    assert agent.status is AgentStatus.ACTIVE
    assert agent.version == 2

    agent.deactivate()
    assert agent.status is AgentStatus.DISABLED
    assert agent.version == 3

    agent.activate()
    assert agent.status is AgentStatus.ACTIVE
    assert agent.version == 4


def test_active_agent_cannot_be_activated_again() -> None:
    agent = create_agent()
    agent.activate()

    with pytest.raises(AgentStatusTransitionError):
        agent.activate()


def test_draft_agent_cannot_be_deactivated() -> None:
    agent = create_agent()

    with pytest.raises(AgentStatusTransitionError):
        agent.deactivate()


def test_update_validates_fields_and_increments_version() -> None:
    agent = create_agent()

    agent.update(name="  Updated  ", max_steps=20, temperature=0)

    assert agent.name == "Updated"
    assert agent.max_steps == 20
    assert agent.temperature == 0
    assert agent.version == 2


def test_agent_validates_assigned_tool_names() -> None:
    agent = create_agent(tool_names=("calculator", "search_logs"))
    assert agent.tool_names == ("calculator", "search_logs")

    with pytest.raises(AgentValidationError):
        create_agent(tool_names=("calculator", "calculator"))
    with pytest.raises(AgentValidationError):
        create_agent(tool_names=("Invalid Tool",))
