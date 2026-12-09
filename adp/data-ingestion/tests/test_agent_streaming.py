# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.agent_runtime import _stream_model_loop
from app.models import AgentMessage, AgentSession, Base


class AgentStreamingTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(
            bind=self.engine,
            class_=Session,
            expire_on_commit=False,
        )
        db = self.factory()
        self.session = AgentSession(
            owner_id="alice",
            title="Long streamed answer",
        )
        db.add(self.session)
        db.commit()
        self.session_id = self.session.id
        db.close()

    def tearDown(self) -> None:
        self.engine.dispose()

    async def test_streamed_answer_continues_after_length_limit(self) -> None:
        payloads: list[dict[str, object]] = []

        def fake_stream(_access_token: str, payload: dict[str, object]):
            payloads.append(payload)
            call_index = len(payloads)

            async def generate():
                content = "第一段" if call_index == 1 else "第二段"
                yield {"type": "content_delta", "content": content}
                yield {
                    "type": "completed",
                    "response": {
                        "choices": [
                            {
                                "finish_reason": (
                                    "length" if call_index == 1 else "stop"
                                ),
                                "message": {"content": content},
                            }
                        ]
                    },
                }

            return generate()

        class FakeMCPContext:
            async def __aenter__(self):
                return object()

            async def __aexit__(self, *_args):
                return None

        db = self.factory()
        try:
            session = db.get(AgentSession, self.session_id)
            assert session is not None
            with (
                patch(
                    "app.agent_runtime._system_prompt",
                    return_value="system",
                ),
                patch(
                    "app.agent_runtime._mcp_session",
                    return_value=FakeMCPContext(),
                ),
                patch(
                    "app.agent_runtime._model_tools",
                    AsyncMock(return_value=[]),
                ),
                patch(
                    "app.agent_runtime.stream_chat_completion",
                    side_effect=fake_stream,
                ),
            ):
                events = [
                    event
                    async for event in _stream_model_loop(
                        db,
                        session,
                        access_token="token",
                    )
                ]

            self.assertEqual(
                [
                    event["content"]
                    for event in events
                    if event["type"] == "content_delta"
                ],
                ["第一段", "第二段"],
            )
            assistant_event = next(
                event
                for event in events
                if event["type"] == "assistant_message"
            )
            self.assertEqual(
                assistant_event["message"]["content"],
                "第一段第二段",
            )
            self.assertEqual(len(payloads), 2)
            self.assertEqual(payloads[0]["max_tokens"], 65536)
            self.assertEqual(payloads[1]["max_tokens"], 65536)
            continuation_messages = payloads[1]["messages"]
            self.assertIsInstance(continuation_messages, list)
            self.assertEqual(continuation_messages[-2]["content"], "第一段")
            self.assertIn("紧接断点", continuation_messages[-1]["content"])

            persisted = db.scalars(
                select(AgentMessage).where(
                    AgentMessage.session_id == self.session_id,
                    AgentMessage.role == "assistant",
                )
            ).all()
            self.assertEqual(len(persisted), 1)
            self.assertEqual(persisted[0].content, "第一段第二段")
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
