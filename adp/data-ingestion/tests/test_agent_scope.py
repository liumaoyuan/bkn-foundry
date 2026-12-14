# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import asyncio
from datetime import UTC, datetime, timedelta
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from types import SimpleNamespace
from uuid import uuid4

from fastapi import HTTPException
from starlette.requests import Request

from app.agent_api import (
    approve_agent_tools_batch,
    create_agent_session,
    delete_agent_session,
    list_agent_sessions,
)
from app.database import SessionLocal, init_database
from app.models import (
    AgentApproval,
    AgentBatchPlan,
    AgentMessage,
    AgentSession,
    new_id,
)
from app.agent_catalog import REPORT_AGENT_KEY
from app.agent_runtime import (
    _mcp_environment,
    _claim_agent_session,
    _history_messages,
    _system_prompt,
    business_error_message,
    resume_after_approval,
    run_agent_turn,
)
from app.schemas import AgentApprovalBatchRequest, AgentSessionCreate


class AgentScopeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_sessions_persist_an_owner(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(owner_id="alice", title="Scoped session")
            db.add(session)
            db.commit()
            db.refresh(session)
            self.assertEqual(session.owner_id, "alice")
            self.assertEqual(session.agent_key, "marine-data-ingestion-agent")
            self.assertEqual(session.agent_type, "ingestion")
            self.assertEqual(session.tool_profile, "data-ingestion")
            self.assertEqual(
                session.approval_profile,
                "data-ingestion-writes",
            )
        finally:
            db.close()

    def test_agent_history_is_persisted_and_filtered_by_agent_key(self) -> None:
        db = SessionLocal()
        owner = f"history-owner-{uuid4().hex}"
        title = f"{owner}-ingestion"
        try:
            ingestion = AgentSession(
                owner_id=owner,
                agent_key="marine-data-ingestion-agent",
                title=title,
            )
            report = AgentSession(
                owner_id=owner,
                agent_key=REPORT_AGENT_KEY,
                title=f"{owner}-report",
            )
            other_owner = AgentSession(
                owner_id=f"{owner}-other",
                agent_key="marine-data-ingestion-agent",
                title=f"{owner}-other",
            )
            other_graph = AgentSession(
                owner_id=owner,
                agent_key="marine-data-ingestion-agent",
                graph_id="other-graph",
                title=f"{owner}-other-graph",
            )
            db.add_all([ingestion, report, other_owner, other_graph])
            db.commit()
            request = Request(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/api/agent/sessions",
                    "headers": [],
                }
            )
            request.state.caller = SimpleNamespace(
                subject=owner,
                access_token="token",
            )
            request.state.data_graph_id = "default"
            sessions = list_agent_sessions(
                request,
                agent_key="marine-data-ingestion-agent",
                db=db,
            )
        finally:
            db.close()
        self.assertEqual(
            [item["title"] for item in sessions],
            [title],
        )
        self.assertEqual(
            sessions[0]["agent_key"],
            "marine-data-ingestion-agent",
        )

    def test_report_graph_session_uses_isolated_profile(self) -> None:
        db = SessionLocal()
        try:
            request = Request(
                {
                    "type": "http",
                    "method": "POST",
                    "path": "/api/agent/sessions",
                    "headers": [],
                }
            )
            request.state.caller = SimpleNamespace(
                subject="alice",
                access_token="token",
            )
            request.state.data_graph_id = "graph-1"
            result = create_agent_session(
                AgentSessionCreate(
                    agent_key="marine-message-graph-agent",
                    title="",
                ),
                request,
                db,
            )
            self.assertEqual(result["agent_key"], "marine-message-graph-agent")
            self.assertEqual(result["graph_id"], "graph-1")
            self.assertEqual(result["agent_type"], "message-graph")
            self.assertEqual(result["tool_profile"], "message-graph-extraction")
            self.assertEqual(result["approval_profile"], "message-graph-writes")
            self.assertEqual(result["title"], "新报文抽取会话")
        finally:
            db.close()

    def test_system_prompt_loads_skills_from_the_control_database(self) -> None:
        db = SessionLocal()
        control_db = MagicMock()
        try:
            session = AgentSession(
                owner_id="alice",
                title="Control skill lookup",
            )
            db.add(session)
            db.commit()
            db.refresh(session)
            with (
                patch(
                    "app.agent_runtime.ControlSessionLocal",
                    return_value=control_db,
                ),
                patch(
                    "app.agent_runtime.get_skill_content",
                    return_value={
                        "content": "control skill",
                        "custom": [],
                    },
                ) as load_skill,
            ):
                prompt = _system_prompt(db, session.id)

            self.assertIn("control skill", prompt)
            load_skill.assert_called_once()
            self.assertIs(load_skill.call_args.args[0], control_db)
            control_db.close.assert_called_once_with()
        finally:
            db.close()

    def test_report_prompt_stays_within_extraction_scope(self) -> None:
        db = SessionLocal()
        control_db = MagicMock()
        try:
            session = AgentSession(
                owner_id="alice",
                agent_key=REPORT_AGENT_KEY,
                title="Report extraction scope",
            )
            db.add(session)
            db.commit()
            db.refresh(session)
            with (
                patch(
                    "app.agent_runtime.ControlSessionLocal",
                    return_value=control_db,
                ),
                patch(
                    "app.agent_runtime.get_skill_content",
                    return_value={"content": "control skill", "custom": []},
                ),
            ):
                prompt = _system_prompt(db, session.id)

            self.assertIn("报文抽取", prompt)
            self.assertIn("页面会自动刷新抽取状态", prompt)
            self.assertNotIn("每隔 2–3 秒", prompt)
            for unrelated in ("GraphRAG", "全文检索", "社区发现", "全局摘要"):
                self.assertNotIn(unrelated, prompt)
        finally:
            db.close()

    def test_ingestion_prompt_uses_latest_persisted_batch_status(self) -> None:
        db = SessionLocal()
        control_db = MagicMock()
        try:
            session = AgentSession(owner_id="alice", title="Batch status")
            db.add(session)
            db.flush()
            plan_id = new_id()
            plan = AgentBatchPlan(
                id=plan_id,
                session_id=session.id,
                data_space_id="default",
                status="completed",
                summary={
                    "total": 2,
                    "completed": 2,
                    "failed": 0,
                    "cancelled": 0,
                    "duplicate": 0,
                    "inserted_count": 5,
                    "updated_count": 0,
                },
            )
            db.add(plan)
            db.commit()
            with (
                patch(
                    "app.agent_runtime.ControlSessionLocal",
                    return_value=control_db,
                ),
                patch(
                    "app.agent_runtime.get_skill_content",
                    return_value={"content": "control skill", "custom": []},
                ),
            ):
                prompt = _system_prompt(db, session.id)

            self.assertIn(f"plan_id={plan_id}", prompt)
            self.assertIn("status=completed", prompt)
            self.assertIn("inserted=5", prompt)
            self.assertIn("数据库最新读取", prompt)
        finally:
            db.close()

    def test_session_claim_is_atomic(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(
                owner_id="alice",
                title="Concurrent turn",
                status="ready",
            )
            db.add(session)
            db.commit()
            db.refresh(session)

            _claim_agent_session(db, session)
            self.assertEqual(session.status, "running")
            with self.assertRaisesRegex(RuntimeError, "正在执行"):
                _claim_agent_session(db, session)
        finally:
            db.close()

    def test_running_session_requires_explicit_force_delete(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(
                owner_id="force-delete-owner",
                title="Stuck session",
                status="running",
            )
            db.add(session)
            db.commit()
            db.refresh(session)
            request = Request(
                {
                    "type": "http",
                    "method": "DELETE",
                    "path": f"/api/agent/sessions/{session.id}",
                    "headers": [],
                }
            )
            request.state.caller = SimpleNamespace(
                subject="force-delete-owner",
                access_token="token",
            )

            with self.assertRaises(HTTPException) as raised:
                delete_agent_session(
                    session.id,
                    request=request,
                    force=False,
                    db=db,
                )
            self.assertEqual(raised.exception.status_code, 409)

            result = delete_agent_session(
                session.id,
                request=request,
                force=True,
                db=db,
            )
            self.assertEqual(result, {"deleted": True})
            self.assertIsNone(db.get(AgentSession, session.id))
        finally:
            db.close()

    def test_history_omits_empty_assistant_turns_after_confirmation(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(owner_id="alice", title="Empty response")
            db.add(session)
            db.commit()
            db.refresh(session)
            db.add_all(
                [
                    AgentMessage(
                        session_id=session.id,
                        role="assistant",
                        content="请回复确认。",
                    ),
                    AgentMessage(session_id=session.id, role="user", content="确认"),
                    AgentMessage(session_id=session.id, role="assistant", content=""),
                ]
            )
            db.commit()

            history = _history_messages(db, session.id)

            self.assertEqual(
                [(item["role"], item["content"]) for item in history],
                [("assistant", "请回复确认。"), ("user", "确认")],
            )
        finally:
            db.close()

    def test_history_orders_tool_results_by_their_assistant_calls(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(owner_id="alice", title="Tool ordering")
            db.add(session)
            db.commit()
            db.refresh(session)
            started = datetime(2026, 12, 6, 10, 0, tzinfo=UTC)
            db.add_all(
                [
                    AgentMessage(
                        session_id=session.id,
                        role="assistant",
                        content="",
                        tool_calls=[
                            {"id": "call-1", "type": "function", "function": {}},
                            {"id": "call-2", "type": "function", "function": {}},
                        ],
                        created_at=started,
                    ),
                    AgentMessage(
                        session_id=session.id,
                        role="tool",
                        name="second",
                        tool_call_id="call-2",
                        content="second",
                        created_at=started + timedelta(microseconds=2),
                    ),
                    AgentMessage(
                        session_id=session.id,
                        role="tool",
                        name="first",
                        tool_call_id="call-1",
                        content="first",
                        created_at=started + timedelta(microseconds=1),
                    ),
                    AgentMessage(
                        session_id=session.id,
                        role="assistant",
                        content="完成",
                        created_at=started + timedelta(seconds=1),
                    ),
                ]
            )
            db.commit()

            history = _history_messages(db, session.id)

            self.assertEqual(
                [
                    (item["role"], item.get("name", ""), item["content"])
                    for item in history
                ],
                [
                    ("assistant", "", ""),
                    ("tool", "first", "first"),
                    ("tool", "second", "second"),
                    ("assistant", "", "完成"),
                ],
            )
        finally:
            db.close()

    def test_approval_resume_failure_does_not_leave_session_running(
        self,
    ) -> None:
        db = SessionLocal()
        session_id = ""
        try:
            session = AgentSession(
                owner_id="alice",
                title="Approval resume failure",
                status="awaiting_approval",
            )
            db.add(session)
            db.commit()
            db.refresh(session)
            session_id = session.id
            with (
                patch(
                    "app.database.session_for_space",
                    return_value=db,
                ),
                patch(
                    "app.agent_runtime._run_model_loop",
                    side_effect=RuntimeError("model unavailable"),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "model unavailable"):
                    asyncio.run(
                        resume_after_approval(
                            session_id,
                            access_token="token",
                            space_id="default",
                        )
                    )
        finally:
            db.close()

        verify = SessionLocal()
        try:
            session = verify.get(AgentSession, session_id)
            self.assertIsNotNone(session)
            self.assertEqual(session.status, "failed")
        finally:
            verify.close()

    def test_turn_failure_marks_persisted_attachment_message(self) -> None:
        db = SessionLocal()
        session_id = ""
        try:
            session = AgentSession(
                owner_id="alice",
                title="Attachment persistence failure",
                status="ready",
            )
            db.add(session)
            db.commit()
            db.refresh(session)
            session_id = session.id
            with (
                patch(
                    "app.database.session_for_space",
                    return_value=db,
                ),
                patch(
                    "app.agent_runtime._run_model_loop",
                    side_effect=RuntimeError("model unavailable"),
                ),
            ):
                with self.assertRaisesRegex(
                    RuntimeError, "model unavailable"
                ) as raised:
                    asyncio.run(
                        run_agent_turn(
                            session_id,
                            access_token="token",
                            user_content="导入附件",
                            space_id="default",
                            attachments=[
                                {
                                    "id": "attachment-1",
                                    "filename": "data.csv",
                                    "file_path": "/tmp/data.csv",
                                }
                            ],
                        )
                    )
            self.assertTrue(
                getattr(
                    raised.exception,
                    "attachments_persisted",
                    False,
                )
            )
        finally:
            db.close()

    def test_mcp_environment_carries_space_session_and_owner(self) -> None:
        environment = _mcp_environment(
            space_id="space-1",
            graph_id="graph-1",
            session_id="session-1",
            actor_subject="alice",
            actor_access_token="user-token",
        )
        self.assertEqual(environment["DATA_INGESTION_SPACE_ID"], "space-1")
        self.assertEqual(environment["DATA_INGESTION_GRAPH_ID"], "graph-1")
        self.assertEqual(
            environment["DATA_INGESTION_AGENT_SESSION_ID"],
            "session-1",
        )
        self.assertEqual(
            environment["DATA_INGESTION_ACTOR_SUBJECT"],
            "alice",
        )
        self.assertEqual(
            environment["DATA_INGESTION_ACTOR_ACCESS_TOKEN"],
            "user-token",
        )

    def test_exception_group_exposes_leaf_business_error(self) -> None:
        group = ExceptionGroup(
            "unhandled errors in a TaskGroup",
            [RuntimeError("入库 API 返回 400：规则抽取基线未通过评测门槛。")],
        )
        self.assertEqual(
            business_error_message(group),
            "入库 API 返回 400：规则抽取基线未通过评测门槛。",
        )

    def test_batch_approval_reports_each_item_in_request_order(self) -> None:
        db = SessionLocal()
        try:
            session = AgentSession(
                owner_id="alice",
                title="Batch approval",
                status="awaiting_approval",
            )
            db.add(session)
            db.flush()
            approvals = [
                AgentApproval(
                    session_id=session.id,
                    message_id="message-1",
                    tool_call_id=f"call-{index}",
                    tool_name="ingest_report_file",
                    arguments={"file_path": f"/tmp/{index}.txt"},
                    status="pending",
                )
                for index in range(1, 3)
            ]
            db.add_all(approvals)
            db.commit()
            request = Request(
                {
                    "type": "http",
                    "method": "POST",
                    "path": (
                        f"/api/agent/sessions/{session.id}/approvals/"
                        "approve-batch"
                    ),
                    "headers": [],
                }
            )
            request.state.data_space_id = "default"
            request.state.caller = SimpleNamespace(
                subject="alice",
                access_token="token",
            )
            order: list[str] = []
            forced_async: list[bool] = []

            async def fake_approve(_db, *, approval, force_async=False, **_kwargs):
                order.append(approval.id)
                forced_async.append(force_async)
                if approval.id == approvals[1].id:
                    raise HTTPException(status_code=409, detail="执行失败")
                return {
                    "approval_id": approval.id,
                    "status": "approved",
                    "success": True,
                    "result": {"ok": True},
                    "error": "",
                }

            with (
                patch(
                    "app.agent_api._approve_one",
                    side_effect=fake_approve,
                ),
                patch(
                    "app.agent_api.resume_after_approval",
                    AsyncMock(return_value={"id": session.id}),
                ),
            ):
                result = asyncio.run(
                    approve_agent_tools_batch(
                        session.id,
                        AgentApprovalBatchRequest(
                            approval_ids=[item.id for item in approvals]
                        ),
                        request,
                        db,
                    )
                )
            self.assertEqual(order, [item.id for item in approvals])
            self.assertEqual(forced_async, [True, True])
            self.assertEqual(result["succeeded"], 1)
            self.assertEqual(result["failed"], 1)
            self.assertTrue(result["items"][0]["success"])
            self.assertFalse(result["items"][1]["success"])
            self.assertEqual(result["items"][1]["error"], "执行失败")
        finally:
            db.close()
