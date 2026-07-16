import pytest

from agentflow.llm.models import CompletionRequest, LLMMessage, MessageRole


def test_completion_request_validates_values() -> None:
    message = LLMMessage(role=MessageRole.USER, content="Hello")

    with pytest.raises(ValueError, match="message"):
        CompletionRequest(messages=())
    with pytest.raises(ValueError, match="temperature"):
        CompletionRequest(messages=(message,), temperature=2.1)
    with pytest.raises(ValueError, match="max_tokens"):
        CompletionRequest(messages=(message,), max_tokens=0)
