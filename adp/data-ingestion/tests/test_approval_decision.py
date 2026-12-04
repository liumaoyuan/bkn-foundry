# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest.mock import patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.agent_runtime import stream_approval_decision
from app.models import (
    AgentApproval,
    AgentMessage,
    AgentSession,
    Base,
    new_id,
)


class ApprovalDecisionTest(unittest.IsolatedAsyncioTestCase):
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
            title="Approval test",
            status="awaiting_approval",
        )
        db.add(self.session)
        db.commit()
        assistant = AgentMessage(
            session_id=self.session.id,
            role="assistant",
            content="",
            tool_calls=[],
        )
        db.add(assistant)
        db.commit()
        self.approval = AgentApproval(
            id=new_id(),
            session_id=self.session.id,
            message_id=assistant.id,
            tool_call_id="call-1",
            tool_name="ingest_batch",
            arguments={"plan_id": "plan-1"},
            status="pending",
        )
        db.add(self.approval)
        db.commit()
        self.session_id = self.session.id
        self.approval_id = self.approval.id
        db.close()

    def tearDown(self) -> None:
        self.engine.dispose()

    async def test_rejection_persists_and_does_not_execute_tool(self) -> None:
        async def fake_model_loop(*_args, **_kwargs):
            if False:
                yield {}

        with (
            patch(
                "app.database.session_for_space",
                return_value=self.factory(),
            ),
            patch(
                "app.agent_runtime._stream_model_loop",
                side_effect=fake_model_loop,
            ),
        ):
            events = [
                event
                async for event in stream_approval_decision(
                    self.session_id,
                    self.approval_id,
                    access_token="",
                    space_id="default",
                    approve=False,
                    reason="用户取消",
                    owner_id="alice",
                )
            ]

        self.assertTrue(
            any(
                event["type"] == "approval_resolved"
                and event["status"] == "rejected"
                for event in events
            )
        )
        db = self.factory()
        try:
            approval = db.get(AgentApproval, self.approval_id)
            self.assertEqual(approval.status, "rejected")
            self.assertEqual(approval.reason, "用户取消")
            tool_messages = db.scalars(
                select(AgentMessage).where(
                    AgentMessage.session_id == self.session_id,
                    AgentMessage.role == "tool",
                )
            ).all()
            self.assertEqual(len(tool_messages), 1)
            self.assertIn("拒绝", tool_messages[0].content)
        finally:
            db.close()
