from app.interfaces.logics import LLMUsedOpenAI


def test_assistant_reasoning_content_survives_request_validation() -> None:
    request = LLMUsedOpenAI(
        messages=[
            {"role": "user", "content": "continue"},
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "inspect the previous tool result",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {"name": "list_datasets", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "content": "{}",
                "tool_call_id": "call-1",
            },
        ]
    )

    payload = request.dict()

    assert payload["messages"][1]["reasoning_content"] == (
        "inspect the previous tool result"
    )
