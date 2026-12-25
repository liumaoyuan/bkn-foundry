from __future__ import annotations

import unittest
from datetime import UTC, datetime, timedelta

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.agent_runtime import _history_messages
from app.models import AgentMessage, AgentSession, Base


class AgentHistoryCompactionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.db = Session(self.engine)
        self.session = AgentSession(owner_id="alice", title="Compaction session")
        self.db.add(self.session)
        self.db.commit()
        self.started_at = datetime(2026, 12, 25, tzinfo=UTC)

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def add_message(self, **kwargs) -> AgentMessage:
        offset = len(self.db.query(AgentMessage).all())
        message = AgentMessage(
            session_id=self.session.id,
            created_at=self.started_at + timedelta(seconds=offset),
            **kwargs,
        )
        self.db.add(message)
        self.db.commit()
        return message

    def test_only_tool_results_before_latest_user_turn_are_compacted(self) -> None:
        old_tool_content = f"OLD_START{'x' * 20000}OLD_END"
        current_tool_content = f"CURRENT_START{'y' * 20000}CURRENT_END"

        self.add_message(role="user", content="第一轮")
        self.add_message(
            role="assistant",
            content="",
            reasoning_content="older reasoning",
            tool_calls=[
                {
                    "id": "old-call",
                    "type": "function",
                    "function": {"name": "plan_batch_ingestion", "arguments": "{}"},
                }
            ],
        )
        self.add_message(
            role="tool",
            name="plan_batch_ingestion",
            tool_call_id="old-call",
            content=old_tool_content,
        )
        self.add_message(role="user", content="第二轮")
        self.add_message(
            role="assistant",
            content="",
            reasoning_content="current reasoning",
            tool_calls=[
                {
                    "id": "current-call",
                    "type": "function",
                    "function": {"name": "get_batch_status", "arguments": "{}"},
                }
            ],
        )
        self.add_message(
            role="tool",
            name="get_batch_status",
            tool_call_id="current-call",
            content=current_tool_content,
        )

        history = _history_messages(self.db, self.session.id)
        old_tool = next(
            item for item in history if item.get("tool_call_id") == "old-call"
        )
        current_tool = next(
            item for item in history if item.get("tool_call_id") == "current-call"
        )
        old_assistant = next(
            item
            for item in history
            if item["role"] == "assistant"
            and item.get("tool_calls", [{}])[0].get("id") == "old-call"
        )

        self.assertLessEqual(len(old_tool["content"]), 6000)
        self.assertIn("较早工具结果已截断", old_tool["content"])
        self.assertIn("OLD_START", old_tool["content"])
        self.assertIn("OLD_END", old_tool["content"])
        self.assertEqual(current_tool["content"], current_tool_content)
        self.assertEqual(old_assistant["reasoning_content"], "older reasoning")

    def test_present_empty_reasoning_content_is_replayed(self) -> None:
        self.add_message(
            role="assistant",
            content="已完成",
            reasoning_content="",
        )

        history = _history_messages(self.db, self.session.id)

        self.assertIn("reasoning_content", history[0])
        self.assertEqual(history[0]["reasoning_content"], "")


if __name__ == "__main__":
    unittest.main()
