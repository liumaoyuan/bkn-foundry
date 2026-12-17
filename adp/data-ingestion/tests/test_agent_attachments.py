#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import base64
import io
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi import FastAPI, HTTPException, UploadFile
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.agent_attachments import (
    _safe_filename,
    cleanup_agent_attachments,
    store_agent_attachment,
    store_agent_attachments,
)
from app.agent_api import (
    cleanup_attachments_after_failed_turn,
    router,
    stream_agent_turn_with_attachment_lifecycle,
    validate_agent_attachments,
)
from app.agent_runtime import (
    _approval_execution_arguments,
    _encrypted_tool_arguments,
    _enforce_report_attachment_manifest,
    _history_messages,
    _redact_tool_arguments,
    _requires_dataset_clarification,
    _sanitized_tool_calls,
    _user_names_dataset,
)
from app.database import get_db
from app.models import AgentApproval, AgentMessage, AgentSession, Base, Dataset


class AgentAttachmentTest(unittest.IsolatedAsyncioTestCase):
    def test_rfc2047_chinese_filename_is_decoded(self) -> None:
        filename = "台湾海军数据入库测试.docx"
        encoded = (
            "=?utf-8?B?"
            + base64.b64encode(filename.encode("utf-8")).decode("ascii")
            + "?="
        )
        self.assertEqual(_safe_filename(encoded), filename)

    async def test_uploaded_attachment_is_stored_inside_an_allowed_root(self) -> None:
        with TemporaryDirectory() as temporary:
            upload = UploadFile(
                file=io.BytesIO(b"name,amount\nbooks,20\n"),
                filename=r"C:\fakepath\sample.csv",
            )
            with patch("app.agent_attachments.MCP_ALLOWED_ROOTS", [temporary]):
                attachment = await store_agent_attachment(
                    owner_id="alice",
                    session_id="session-1",
                    upload=upload,
                )
                stored_path = Path(attachment["file_path"])

                self.assertEqual(attachment["filename"], "sample.csv")
                self.assertEqual(attachment["file_type"], "csv")
                self.assertTrue(stored_path.is_file())
                self.assertTrue(stored_path.is_relative_to(Path(temporary).resolve()))

                cleanup_agent_attachments([attachment])
                self.assertFalse(stored_path.exists())

    async def test_multi_attachment_keeps_valid_files_when_one_is_invalid(self) -> None:
        with TemporaryDirectory() as temporary:
            uploads = [
                UploadFile(
                    file=io.BytesIO(b"name,amount\nbooks,20\n"),
                    filename="valid.csv",
                ),
                UploadFile(file=io.BytesIO(b""), filename="empty.csv"),
            ]
            with patch("app.agent_attachments.MCP_ALLOWED_ROOTS", [temporary]):
                attachments, errors = await store_agent_attachments(
                    owner_id="alice",
                    session_id="session-multi",
                    uploads=uploads,
                )
                self.assertEqual(
                    [item["filename"] for item in attachments], ["valid.csv"]
                )
                self.assertEqual(errors[0]["filename"], "empty.csv")
                self.assertIn("为空", errors[0]["error"])
                self.assertTrue(Path(attachments[0]["file_path"]).is_file())
                cleanup_agent_attachments(attachments)

    async def test_multi_attachment_count_limit_is_enforced(self) -> None:
        uploads = [
            UploadFile(file=io.BytesIO(b"a\n1\n"), filename="a.csv"),
            UploadFile(file=io.BytesIO(b"b\n2\n"), filename="b.csv"),
        ]
        with patch("app.agent_attachments.AGENT_MAX_ATTACHMENTS", 1):
            with self.assertRaises(HTTPException) as raised:
                await store_agent_attachments(
                    owner_id="alice",
                    session_id="session-limit",
                    uploads=uploads,
                )
        self.assertEqual(raised.exception.status_code, 413)

    async def test_multi_attachment_total_size_limit_is_enforced(self) -> None:
        with TemporaryDirectory() as temporary:
            upload = UploadFile(
                file=io.BytesIO(b"name,amount\nbooks,20\n"),
                filename="large.csv",
            )
            with (
                patch("app.agent_attachments.MCP_ALLOWED_ROOTS", [temporary]),
                patch(
                    "app.agent_attachments.AGENT_MAX_ATTACHMENT_TOTAL_BYTES",
                    1,
                ),
            ):
                with self.assertRaises(HTTPException) as raised:
                    await store_agent_attachments(
                        owner_id="alice",
                        session_id="session-total-limit",
                        uploads=[upload],
                    )
        self.assertEqual(raised.exception.status_code, 422)

    def test_report_agent_rejects_spoofed_file_extension(self) -> None:
        session = AgentSession(
            owner_id="alice",
            agent_key="marine-message-graph-agent",
        )
        with self.assertRaises(HTTPException) as raised:
            validate_agent_attachments(
                session,
                [
                    {
                        "filename": "spoofed.pdf",
                        "file_type": "video",
                    }
                ],
            )
        self.assertEqual(raised.exception.status_code, 400)

    def test_report_agent_accepts_all_supported_detected_types(self) -> None:
        session = AgentSession(
            owner_id="alice",
            agent_key="marine-message-graph-agent",
        )
        validate_agent_attachments(
            session,
            supported := [
                {"filename": "report.txt", "file_type": "txt"},
                {"filename": "report.md", "file_type": "txt"},
                {"filename": "report.pdf", "file_type": "pdf"},
                {"filename": "report.docx", "file_type": "document"},
                {"filename": "bulletin.csv", "file_type": "csv"},
                {"filename": "bulletin.xlsx", "file_type": "excel"},
                {"filename": "bulletins.zip", "file_type": "unknown"},
                {"filename": "annotated.png", "file_type": "image"},
            ],
        )
        self.assertTrue(
            all(
                item["recommended_pipeline"] == "report_graph_standard"
                for item in supported
            )
        )

    async def test_stream_cleanup_preserves_persisted_attachment_only(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            with patch("app.agent_attachments.MCP_ALLOWED_ROOTS", [temporary]):
                failed_upload = UploadFile(
                    file=io.BytesIO(b"name,amount\nbooks,20\n"),
                    filename="failed.csv",
                )
                failed_attachment = await store_agent_attachment(
                    owner_id="alice",
                    session_id="session-failed",
                    upload=failed_upload,
                )

                async def events():
                    yield {"type": "error", "message": "model failed"}

                received = [
                    event
                    async for event in stream_agent_turn_with_attachment_lifecycle(
                        events(),
                        [failed_attachment],
                    )
                ]
                self.assertEqual(received[0]["type"], "error")
                self.assertFalse(Path(failed_attachment["file_path"]).exists())

                persisted_upload = UploadFile(
                    file=io.BytesIO(b"name,amount\nbooks,20\n"),
                    filename="persisted.csv",
                )
                persisted_attachment = await store_agent_attachment(
                    owner_id="alice",
                    session_id="session-persisted",
                    upload=persisted_upload,
                )

                async def persisted_events():
                    yield {
                        "type": "user_message",
                        "message_id": "message-1",
                    }
                    yield {"type": "done"}

                [
                    event
                    async for event in stream_agent_turn_with_attachment_lifecycle(
                        persisted_events(),
                        [persisted_attachment],
                    )
                ]
                self.assertTrue(Path(persisted_attachment["file_path"]).exists())
                cleanup_agent_attachments([persisted_attachment])

    async def test_non_stream_cleanup_respects_persisted_message(self) -> None:
        with TemporaryDirectory() as temporary:
            with patch("app.agent_attachments.MCP_ALLOWED_ROOTS", [temporary]):
                upload = UploadFile(
                    file=io.BytesIO(b"name,amount\nbooks,20\n"),
                    filename="persisted.csv",
                )
                persisted = await store_agent_attachment(
                    owner_id="alice",
                    session_id="session-persisted",
                    upload=upload,
                )
                persisted_error = RuntimeError("model failed")
                setattr(persisted_error, "attachments_persisted", True)
                cleanup_attachments_after_failed_turn(
                    persisted_error,
                    [persisted],
                )
                self.assertTrue(Path(persisted["file_path"]).exists())
                cleanup_agent_attachments([persisted])

                failed_upload = UploadFile(
                    file=io.BytesIO(b"name,amount\nbooks,20\n"),
                    filename="failed.csv",
                )
                failed = await store_agent_attachment(
                    owner_id="alice",
                    session_id="session-failed",
                    upload=failed_upload,
                )
                cleanup_attachments_after_failed_turn(
                    RuntimeError("claim failed"),
                    [failed],
                )
                self.assertFalse(Path(failed["file_path"]).exists())

    async def test_report_stream_route_accepts_the_seven_supported_samples(
        self,
    ) -> None:
        engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        db = factory()
        session = AgentSession(
            owner_id="alice",
            agent_key="marine-message-graph-agent",
            title="Attachment route regression",
        )
        db.add(session)
        db.commit()
        db.refresh(session)
        attachments = [
            {
                "id": f"attachment-{index}",
                "filename": filename,
                "file_type": file_type,
                "file_path": f"/tmp/{filename}",
            }
            for index, (filename, file_type) in enumerate(
                (
                    ("01.txt", "txt"),
                    ("02.md", "txt"),
                    ("03.docx", "document"),
                    ("04.pdf", "pdf"),
                    ("05.pdf", "pdf"),
                    ("README.md", "txt"),
                    ("expected.md", "txt"),
                )
            )
        ]

        async def fake_store_attachments(
            *,
            owner_id,
            session_id,
            uploads,
        ):
            self.assertEqual(owner_id, "alice")
            self.assertEqual(session_id, session.id)
            self.assertEqual(len(uploads), 7)
            return attachments, []

        async def fake_stream(*args, **kwargs):
            yield {
                "type": "user_message",
                "message_id": "message-1",
            }
            yield {"type": "done"}

        app = FastAPI()

        @app.middleware("http")
        async def set_context(request, call_next):
            request.state.caller = SimpleNamespace(
                subject="alice",
                access_token="test-token",
            )
            request.state.data_space_id = "default"
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: db
        with (
            patch(
                "app.agent_api.store_agent_attachments",
                side_effect=fake_store_attachments,
            ),
            patch(
                "app.agent_api.stream_agent_turn",
                side_effect=fake_stream,
            ),
        ):
            response = TestClient(app).post(
                f"/api/agent/sessions/{session.id}/messages/attachments/stream",
                data={"content": "验证混合附件"},
                files=[
                    (
                        "files",
                        (
                            item["filename"],
                            b"x",
                            "application/octet-stream",
                        ),
                    )
                    for item in attachments
                ],
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertIn('"type": "user_message"', response.text)
        db.close()
        engine.dispose()


class AgentHistoryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.db = Session(self.engine)
        self.session = AgentSession(owner_id="alice", title="Attachment session")
        self.db.add(self.session)
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_history_exposes_attachment_path_to_the_model(self) -> None:
        self.db.add(
            AgentMessage(
                session_id=self.session.id,
                role="user",
                content="请入库",
                attachments=[
                    {
                        "id": "attachment-1",
                        "filename": "orders.csv",
                        "file_type": "csv",
                        "size": 24,
                        "file_path": "/data/agent-uploads/orders.csv",
                    }
                ],
            )
        )
        self.db.commit()

        history = _history_messages(self.db, self.session.id)

        self.assertIn("[用户上传附件]", history[0]["content"])
        self.assertIn("file_path=/data/agent-uploads/orders.csv", history[0]["content"])

    def test_report_attachment_manifest_binds_rule_and_table_type_per_file(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            doc_path = str(Path(temporary) / "report.txt")
            table_path = str(Path(temporary) / "generic.csv")
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    content="\n".join(
                        [
                            "[本次附件处理清单]",
                            "mode=agent",
                            "- file_name=report.txt; file_type=txt; category=document; table_type=; rule_profile_id=doc-rule; rule_source=user",
                            "- file_name=generic.csv; file_type=csv; category=spreadsheet_table; table_type=spreadsheet_table; rule_profile_id=sheet-rule; rule_source=user",
                        ]
                    ),
                    attachments=[
                        {
                            "id": "attachment-doc",
                            "filename": "report.txt",
                            "file_type": "txt",
                            "file_path": doc_path,
                        },
                        {
                            "id": "attachment-table",
                            "filename": "generic.csv",
                            "file_type": "csv",
                            "file_path": table_path,
                        },
                    ],
                )
            )
            self.db.commit()

            _enforce_report_attachment_manifest(
                self.db,
                self.session.id,
                "ingest_report_file",
                {
                    "file_path": doc_path,
                    "table_type": "",
                    "rule_profile_id": "doc-rule",
                },
            )
            _enforce_report_attachment_manifest(
                self.db,
                self.session.id,
                "ingest_report_file",
                {
                    "file_path": table_path,
                    "table_type": "spreadsheet_table",
                    "rule_profile_id": "sheet-rule",
                },
            )
            with self.assertRaisesRegex(ValueError, "rule_profile_id"):
                _enforce_report_attachment_manifest(
                    self.db,
                    self.session.id,
                    "ingest_report_file",
                    {
                        "file_path": doc_path,
                        "table_type": "",
                        "rule_profile_id": "",
                    },
                )
            with self.assertRaisesRegex(ValueError, "table_type"):
                _enforce_report_attachment_manifest(
                    self.db,
                    self.session.id,
                    "ingest_report_file",
                    {
                        "file_path": table_path,
                        "table_type": "shooting_bulletin",
                        "rule_profile_id": "sheet-rule",
                    },
                )
            with self.assertRaisesRegex(ValueError, "不属于本轮用户上传的附件"):
                _enforce_report_attachment_manifest(
                    self.db,
                    self.session.id,
                    "ingest_report_file",
                    {
                        "file_path": str(Path(temporary) / "other.txt"),
                        "table_type": "",
                        "rule_profile_id": "doc-rule",
                    },
                )

    def test_report_attachment_manifest_rejects_unmapped_generic_table(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            table_path = str(Path(temporary) / "generic.csv")
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    content=(
                        "[本次附件处理清单]\n"
                        "- file_name=generic.csv; file_type=csv; "
                        "category=spreadsheet_table; table_type=spreadsheet_table; "
                        "rule_profile_id=; rule_source=default"
                    ),
                    attachments=[
                        {
                            "id": "attachment-table",
                            "filename": "generic.csv",
                            "file_type": "csv",
                            "file_path": table_path,
                        }
                    ],
                )
            )
            self.db.commit()

            with self.assertRaisesRegex(ValueError, "映射规则"):
                _enforce_report_attachment_manifest(
                    self.db,
                    self.session.id,
                    "ingest_report_file",
                    {
                        "file_path": table_path,
                        "table_type": "spreadsheet_table",
                        "rule_profile_id": "",
                    },
                )

    def test_report_manifest_only_applies_to_latest_user_turn(self) -> None:
        with TemporaryDirectory() as temporary:
            doc_path = str(Path(temporary) / "report.txt")
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    content=(
                        "[本次附件处理清单]\n"
                        "- file_name=report.txt; file_type=txt; category=document; "
                        "table_type=; rule_profile_id=doc-rule; rule_source=user"
                    ),
                    attachments=[
                        {
                            "id": "attachment-doc",
                            "filename": "report.txt",
                            "file_type": "txt",
                            "file_path": doc_path,
                        }
                    ],
                )
            )
            self.db.commit()
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    content="继续处理",
                )
            )
            self.db.commit()

            _enforce_report_attachment_manifest(
                self.db,
                self.session.id,
                "ingest_report_file",
                {
                    "file_path": doc_path,
                    "table_type": "",
                    "rule_profile_id": "",
                },
            )

    def test_dataset_mention_is_detected_before_requesting_clarification(self) -> None:
        self.db.add(
            Dataset(
                id="dataset-1",
                name="销售订单",
                slug="sales-orders",
                data_type="tabular",
            )
        )
        self.db.commit()

        self.assertTrue(_user_names_dataset(self.db, "请导入到销售订单"))
        self.assertTrue(_user_names_dataset(self.db, "请导入到 dataset-1"))
        self.assertFalse(_user_names_dataset(self.db, "请帮我导入这个文件"))
        self.assertTrue(
            _requires_dataset_clarification(
                self.db,
                "请帮我导入这个文件",
                [{"id": "attachment-1"}],
            )
        )
        self.assertFalse(
            _requires_dataset_clarification(
                self.db,
                "请导入到销售订单",
                [{"id": "attachment-1"}],
            )
        )

    def test_sensitive_tool_arguments_are_redacted_and_encrypted(self) -> None:
        arguments = {
            "name": "secure source",
            "config": {
                "headers": {"Authorization": "Bearer secret-token"},
                "host": "db.internal",
                "password": "plain-secret",
                "private_key": "PRIVATE KEY",
            },
        }
        redacted = _redact_tool_arguments(arguments)
        self.assertEqual(
            redacted["config"]["password"],
            "[REDACTED]",
        )
        self.assertEqual(
            redacted["config"]["headers"]["Authorization"],
            "[REDACTED]",
        )
        self.assertEqual(redacted["config"]["host"], "db.internal")

        tool_calls = [
            {
                "id": "call-1",
                "type": "function",
                "function": {
                    "name": "create_source",
                    "arguments": '{"config":{"password":"plain-secret"}}',
                },
            }
        ]
        self.assertNotIn(
            "plain-secret",
            _sanitized_tool_calls(tool_calls)[0]["function"]["arguments"],
        )

        approval = AgentApproval(
            arguments=redacted,
            arguments_encrypted=_encrypted_tool_arguments(arguments),
        )
        self.assertEqual(_approval_execution_arguments(approval), arguments)



if __name__ == "__main__":
    unittest.main()
