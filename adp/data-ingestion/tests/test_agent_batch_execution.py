# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.requests import Request

from app.agent_batch_api import _owned_plan, create_plan_dataset_records
from app.agent_batch_service import (
    _dataset_accepts_group,
    _execute_item,
    _refresh_plan_summary,
    cancel_batch_plan,
    create_batch_plan,
    create_plan_datasets,
    inspect_attachments,
    recover_interrupted_batch_plans,
    retry_batch_items,
    run_batch_plan_job,
)
from app.dataset_service import (
    resolve_dataset_reference,
    targetable_dataset_ids,
)
from app.models import (
    AgentBatchGroup,
    AgentBatchItem,
    AgentBatchPlan,
    AgentBatchRun,
    AgentMessage,
    AgentSession,
    Base,
    Dataset,
    DatasetTable,
    IngestionRun,
    new_id,
)
from app.schemas import AgentBatchPlanCreate, BatchGroupSpec


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class AgentBatchExecutionTest(unittest.TestCase):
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
            autoflush=False,
            expire_on_commit=False,
        )
        self.db = self.factory()
        self.session = AgentSession(owner_id="alice", title="Batch")
        self.dataset = Dataset(
            id="dataset-batch",
            name="批量测试资料",
            slug="batch-test",
            data_type="tabular",
        )
        self.media_dataset = Dataset(
            id="dataset-media-batch",
            name="批量媒体资料",
            slug="batch-media-test",
            data_type="media",
        )
        self.document_dataset = Dataset(
            id="dataset-document-batch",
            name="批量文档资料",
            slug="batch-document-test",
            data_type="document",
        )
        self.mixed_dataset = Dataset(
            id="dataset-mixed-batch",
            name="批量混合资料",
            slug="batch-mixed-test",
            data_type="mixed",
            source_metadata={"allow_mixed_data_types": True},
        )
        self.db.add_all(
            [
                self.session,
                self.dataset,
                self.media_dataset,
                self.document_dataset,
                self.mixed_dataset,
            ]
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_ocr_dataset_accepts_document_and_media_groups(self) -> None:
        self.assertTrue(
            _dataset_accepts_group(
                data_type_group="document_group",
                data_type="ocr",
                allow_mixed_data_types=False,
            )
        )
        self.assertTrue(
            _dataset_accepts_group(
                data_type_group="media_group",
                data_type="ocr",
                allow_mixed_data_types=False,
            )
        )
        self.assertFalse(
            _dataset_accepts_group(
                data_type_group="tabular_group",
                data_type="ocr",
                allow_mixed_data_types=False,
            )
        )

    def _plan(self, attachment: dict, *, file_type: str, filename: str) -> AgentBatchItem:
        plan = AgentBatchPlan(
            id=new_id(),
            session_id=self.session.id,
            data_space_id="default",
            status="approved",
            created_by="alice",
        )
        group = AgentBatchGroup(
            id=new_id(),
            plan_id=plan.id,
            data_type_group="tabular_group",
            file_types=[file_type],
            attachment_ids=[attachment["id"]],
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            dataset_action="use_existing",
        )
        item = AgentBatchItem(
            id=new_id(),
            plan_id=plan.id,
            group_id=group.id,
            attachment_id=attachment["id"],
            file_path=attachment["file_path"],
            filename=filename,
            file_type=file_type,
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            dataset_action="use_existing",
            status="queued",
        )
        self.db.add_all([plan, group, item])
        self.db.add(
            AgentMessage(
                session_id=self.session.id,
                role="user",
                content="",
                attachments=[attachment],
            )
        )
        self.db.commit()
        return item

    def _request(self) -> Request:
        request = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/api/agent/batches/missing/datasets",
                "headers": [],
                "query_string": b"",
                "scheme": "http",
                "server": ("testserver", 80),
                "client": ("testclient", 50000),
            }
        )
        request.state.caller = SimpleNamespace(subject="alice")
        return request

    def _fake_run_pipeline(self, run_id: str, _space_id: str):
        db = self.factory()
        try:
            run = db.get(IngestionRun, run_id)
            run.status = "success"
            run.inserted_count = 2
            db.commit()
        finally:
            db.close()

    def test_non_excel_item_records_run_and_counts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "orders.csv"
            path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            attachment = {
                "id": "attachment-csv",
                "sha256": "abc",
                "file_path": str(path),
            }
            item = self._plan(attachment, file_type="csv", filename=path.name)

            def fake_create(db: Session, **kwargs):
                run = IngestionRun(
                    id=new_id(),
                    dataset_id=kwargs["dataset_id"],
                    template_code=kwargs["template_code"],
                    status="queued",
                    original_name=kwargs["filename"],
                    file_type="csv",
                    fingerprint="abc",
                )
                db.add(run)
                db.commit()
                return run

            with (
                patch("app.database.session_for_space", return_value=self.factory()),
                patch("app.agent_batch_service.create_ingestion_run", side_effect=fake_create),
                patch("app.agent_batch_service.find_duplicate_ingestion_run", return_value=None),
                patch(
                    "app.agent_batch_service.run_pipeline",
                    side_effect=self._fake_run_pipeline,
                ),
            ):
                status = _execute_item(item.id, "default")

            self.db.expire_all()
            stored = self.db.get(AgentBatchItem, item.id)
            self.assertEqual(status, "completed")
            self.assertEqual(len(stored.runs), 1)
            self.assertEqual(stored.runs[0].inserted_count, 2)

    def test_structured_item_passes_streaming_source_path_to_run(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "records.xml"
            path.write_text(
                "<root><record><id>1</id></record>"
                "<record><id>2</id></record></root>",
                encoding="utf-8",
            )
            attachment = {
                "id": "attachment-structured",
                "sha256": "structured-sha",
                "file_path": str(path),
            }
            item = self._plan(
                attachment,
                file_type="structured",
                filename=path.name,
            )
            item.template_code = "structured_standard"
            group = self.db.get(AgentBatchGroup, item.group_id)
            assert group is not None
            group.template_code = "structured_standard"
            self.db.commit()
            captured: dict = {}

            def fake_create(db: Session, **kwargs):
                captured.update(kwargs)
                run = IngestionRun(
                    id=new_id(),
                    dataset_id=kwargs["dataset_id"],
                    table_id=kwargs["table_id"],
                    template_code=kwargs["template_code"],
                    status="queued",
                    original_name=kwargs["filename"],
                    file_type="structured",
                    fingerprint="structured-sha",
                )
                db.add(run)
                db.commit()
                return run

            with (
                patch("app.database.session_for_space", return_value=self.factory()),
                patch(
                    "app.agent_batch_service.create_ingestion_run",
                    side_effect=fake_create,
                ),
                patch(
                    "app.agent_batch_service.run_pipeline",
                    side_effect=self._fake_run_pipeline,
                ),
            ):
                status = _execute_item(item.id, "default")

            self.assertEqual(status, "completed")
            self.assertEqual(
                captured.get("source_path_override"),
                str(path.resolve()),
            )
            self.assertEqual(captured.get("content"), b"")
            self.assertEqual(
                captured.get("template_code"),
                "structured_standard",
            )

    def test_items_targeting_same_dataset_execute_sequentially(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            first_path = Path(temporary) / "first.csv"
            second_path = Path(temporary) / "second.csv"
            first_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            second_path.write_text("id,name\n2,beta\n", encoding="utf-8")
            first = self._plan(
                {
                    "id": "attachment-first",
                    "sha256": "first",
                    "file_path": str(first_path),
                },
                file_type="csv",
                filename=first_path.name,
            )
            second = AgentBatchItem(
                id=new_id(),
                plan_id=first.plan_id,
                group_id=first.group_id,
                attachment_id="attachment-second",
                file_path=str(second_path),
                filename=second_path.name,
                file_type="csv",
                template_code="tabular_standard",
                target_dataset_id=self.dataset.id,
                target_dataset_name=self.dataset.name,
                dataset_action="use_existing",
                status="queued",
            )
            self.db.add(second)
            self.db.commit()

            lock = threading.Lock()
            active = 0
            max_active = 0
            executed: list[str] = []

            def fake_execute(
                item_id: str,
                _space_id: str,
                _publish_context=None,
                _batch_id: str = "",
            ) -> str:
                nonlocal active, max_active
                with lock:
                    active += 1
                    max_active = max(max_active, active)
                    executed.append(item_id)
                time.sleep(0.05)
                with lock:
                    active -= 1
                return "completed"

            with (
                patch("app.database.session_for_space", return_value=self.factory()),
                patch(
                    "app.agent_batch_service._execute_item",
                    side_effect=fake_execute,
                ),
            ):
                run_batch_plan_job(first.plan_id, "default")

            self.assertEqual(max_active, 1)
            self.assertEqual(set(executed), {first.id, second.id})

    def test_failed_item_retry_reuses_the_same_empty_table(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "warships.csv"
            path.write_text("id,length\nS18,64.41公尺\n", encoding="utf-8")
            attachment = {
                "id": "attachment-retry",
                "sha256": "agent-retry-sha",
                "file_path": str(path),
            }
            item = self._plan(attachment, file_type="csv", filename=path.name)
            pipeline_calls = 0

            def fake_create_run(db: Session, **kwargs):
                run = IngestionRun(
                    id=new_id(),
                    dataset_id=kwargs["dataset_id"],
                    table_id=kwargs["table_id"],
                    template_code=kwargs["template_code"],
                    status="queued",
                    original_name=kwargs["filename"],
                    file_type="csv",
                    fingerprint="agent-retry-sha",
                )
                db.add(run)
                db.commit()
                return run

            def pipeline_side_effect(run_id: str, _space_id: str):
                nonlocal pipeline_calls
                pipeline_calls += 1
                db = self.factory()
                try:
                    run = db.get(IngestionRun, run_id)
                    if pipeline_calls == 1:
                        run.status = "failed"
                        run.error_message = "simulated validation failure"
                        run.error_count = 1
                    else:
                        run.status = "success"
                        run.inserted_count = 1
                    db.commit()
                finally:
                    db.close()

            with (
                patch("app.database.session_for_space", return_value=self.factory()),
                patch(
                    "app.agent_batch_service.create_ingestion_run",
                    side_effect=fake_create_run,
                ),
                patch(
                    "app.agent_batch_service.run_pipeline",
                    side_effect=pipeline_side_effect,
                ),
            ):
                first_status = _execute_item(item.id, "default")
                self.db.expire_all()
                first_item = self.db.get(AgentBatchItem, item.id)
                first_table_id = first_item.target_table_id
                second_status = _execute_item(item.id, "default")

            self.db.expire_all()
            stored = self.db.get(AgentBatchItem, item.id)
            self.assertEqual(first_status, "failed")
            self.assertEqual(second_status, "completed", stored.error)
            self.assertEqual(stored.target_table_id, first_table_id)
            self.assertEqual(pipeline_calls, 2)
            self.assertEqual(
                {run.status for run in stored.runs},
                {"failed", "completed"},
            )
            table = self.db.get(DatasetTable, first_table_id)
            self.assertEqual(table.record_count, 0)

    def test_batch_plan_aggregates_files_and_creates_a_dataset_suggestion(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = []
            for index, name in enumerate(("first.csv", "second.csv"), start=1):
                path = Path(temporary) / name
                path.write_text(f"id,name\n{index},alpha\n", encoding="utf-8")
                paths.append(path)
            attachments = [
                {
                    "id": f"attachment-{index}",
                    "filename": path.name,
                    "file_path": str(path),
                    "file_type": "csv",
                    "size": path.stat().st_size,
                    "sha256": str(index) * 64,
                    "recommended_pipeline": "tabular_standard",
                }
                for index, path in enumerate(paths, start=1)
            ]
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    content="",
                    attachments=attachments,
                )
            )
            self.db.commit()
            payload = AgentBatchPlanCreate(
                data_space_id="default",
                attachment_ids=[item["id"] for item in attachments],
                groups=[
                    BatchGroupSpec(
                        data_type_group="tabular_group",
                        template_code="tabular_standard",
                        attachment_ids=[item["id"] for item in attachments],
                        dataset_ref="新表格资料",
                        target_dataset_name="新表格资料",
                        dataset_action="create_dataset",
                        dataset_create_spec={
                            "name": "新表格资料",
                            "data_type": "tabular",
                            "upsert_keys": [],
                        },
                    )
                ],
            )
            plan = create_batch_plan(
                self.db,
                session=self.session,
                space_id="default",
                payload=payload,
            )
            self.assertEqual(plan.status, "draft")
            self.assertEqual(len(plan.groups), 1)
            self.assertEqual(len(plan.items), 2)
            self.assertEqual(plan.groups[0].dataset_action, "create_dataset")
            self.assertEqual(plan.groups[0].target_dataset_name, "新表格资料")
            self.assertEqual(plan.summary["total"], 2)
            self.assertEqual(
                resolve_dataset_reference(self.db, "新表格资料")["status"],
                "missing",
            )
            ready = create_plan_datasets(self.db, plan)
            self.assertEqual(ready.groups[0].status, "dataset_ready")
            self.assertTrue(ready.groups[0].target_dataset_id)
            self.assertIsNotNone(
                self.db.get(Dataset, ready.groups[0].target_dataset_id)
            )

    def test_mixed_file_plan_uses_separate_groups_and_pipelines(self) -> None:
        from docx import Document as DocxDocument
        from PIL import Image

        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "orders.csv"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            image_path = Path(temporary) / "photo.png"
            Image.new("RGB", (8, 8), color="blue").save(image_path)
            document_path = Path(temporary) / "report.docx"
            document = DocxDocument()
            document.add_paragraph("marine report")
            document.save(document_path)
            attachments = [
                {
                    "id": "mixed-csv",
                    "filename": csv_path.name,
                    "file_path": str(csv_path),
                    "file_type": "csv",
                    "sha256": "a" * 64,
                },
                {
                    "id": "mixed-image",
                    "filename": image_path.name,
                    "file_path": str(image_path),
                    "file_type": "image",
                    "sha256": "b" * 64,
                },
                {
                    "id": "mixed-document",
                    "filename": document_path.name,
                    "file_path": str(document_path),
                    "file_type": "document",
                    "sha256": "c" * 64,
                },
            ]
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=attachments,
                )
            )
            self.db.commit()
            payload = AgentBatchPlanCreate(
                attachment_ids=[
                    "mixed-csv",
                    "mixed-image",
                    "mixed-document",
                ],
                groups=[
                    BatchGroupSpec(
                        data_type_group="tabular_group",
                        template_code="tabular_standard",
                        attachment_ids=["mixed-csv"],
                        target_dataset_id=self.dataset.id,
                    ),
                    BatchGroupSpec(
                        data_type_group="media_group",
                        template_code="media_standard",
                        attachment_ids=["mixed-image"],
                        target_dataset_id=self.media_dataset.id,
                    ),
                    BatchGroupSpec(
                        data_type_group="document_group",
                        template_code="document_standard",
                        attachment_ids=["mixed-document"],
                        target_dataset_id=self.document_dataset.id,
                    ),
                ],
            )
            plan = create_batch_plan(
                self.db,
                session=self.session,
                space_id="default",
                payload=payload,
            )
        self.assertEqual(
            {group.data_type_group for group in plan.groups},
            {"tabular_group", "media_group", "document_group"},
        )
        self.assertEqual(
            {group.template_code for group in plan.groups},
            {"tabular_standard", "media_standard", "document_standard"},
        )
        self.assertEqual(len(plan.items), 3)

    def test_incompatible_pipeline_override_is_rejected_during_planning(self) -> None:
        from PIL import Image

        with tempfile.TemporaryDirectory() as temporary:
            image_path = Path(temporary) / "photo.png"
            Image.new("RGB", (8, 8), color="green").save(image_path)
            attachment = {
                "id": "incompatible-image",
                "filename": image_path.name,
                "file_path": str(image_path),
                "file_type": "image",
                "sha256": "c" * 64,
            }
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=[attachment],
                )
            )
            self.db.commit()
            payload = AgentBatchPlanCreate(
                attachment_ids=[attachment["id"]],
                groups=[
                    BatchGroupSpec(
                        data_type_group="media_group",
                        template_code="tabular_standard",
                        attachment_ids=[attachment["id"]],
                        target_dataset_id=self.media_dataset.id,
                    )
                ],
            )
            with patch(
                "app.agent_batch_service.load_pipeline_template",
                return_value=SimpleNamespace(supported_types=["csv"]),
            ):
                with self.assertRaisesRegex(ValueError, "不兼容"):
                    create_batch_plan(
                        self.db,
                        session=self.session,
                        space_id="default",
                        payload=payload,
                    )

    def test_attachment_inspection_reports_duplicates_and_unknown_types(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first.csv"
            second = Path(temporary) / "second.csv"
            unknown = Path(temporary) / "payload.bin"
            first.write_text("id,name\n1,alpha\n", encoding="utf-8")
            second.write_bytes(first.read_bytes())
            unknown.write_bytes(b"\x00\x01\x02")
            attachments = [
                {
                    "id": "duplicate-1",
                    "filename": first.name,
                    "file_path": str(first),
                    "file_type": "csv",
                    "sha256": "unused",
                },
                {
                    "id": "duplicate-2",
                    "filename": second.name,
                    "file_path": str(second),
                    "file_type": "csv",
                    "sha256": "unused",
                },
                {
                    "id": "unknown-1",
                    "filename": unknown.name,
                    "file_path": str(unknown),
                    "file_type": "unknown",
                    "sha256": "unused",
                },
            ]
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=attachments,
                )
            )
            self.db.commit()
            result = inspect_attachments(
                self.db,
                session=self.session,
                attachment_ids=[
                    "duplicate-1",
                    "duplicate-2",
                    "unknown-1",
                ],
            )
        by_id = {item["attachment_id"]: item for item in result["items"]}
        self.assertTrue(by_id["duplicate-2"]["duplicate"])
        self.assertEqual(by_id["unknown-1"]["data_type_group"], "unknown")
        self.assertTrue(
            any("未知类型" in warning for warning in result["warnings"])
        )

    def test_mixed_categories_pointing_to_one_dataset_are_warned(self) -> None:
        from PIL import Image

        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "table.csv"
            image_path = Path(temporary) / "image.png"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            Image.new("RGB", (8, 8), color="red").save(image_path)
            attachments = [
                {
                    "id": "same-target-csv",
                    "filename": csv_path.name,
                    "file_path": str(csv_path),
                    "file_type": "csv",
                },
                {
                    "id": "same-target-image",
                    "filename": image_path.name,
                    "file_path": str(image_path),
                    "file_type": "image",
                },
            ]
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=attachments,
                )
            )
            self.db.commit()
            plan = create_batch_plan(
                self.db,
                session=self.session,
                space_id="default",
                payload=AgentBatchPlanCreate(
                    attachment_ids=["same-target-csv", "same-target-image"],
                    groups=[
                        BatchGroupSpec(
                            data_type_group="tabular_group",
                            template_code="tabular_standard",
                            attachment_ids=["same-target-csv"],
                            target_dataset_id=self.mixed_dataset.id,
                        ),
                        BatchGroupSpec(
                            data_type_group="media_group",
                            template_code="media_standard",
                            attachment_ids=["same-target-image"],
                            target_dataset_id=self.mixed_dataset.id,
                            dataset_action="use_existing",
                        ),
                    ],
                ),
            )
        self.assertTrue(
            any(
                "指向同一数据集" in warning
                and "允许混合" in warning
                for warning in plan.warnings
            )
        )

    def test_mixed_categories_reject_single_type_dataset(self) -> None:
        from PIL import Image

        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "table.csv"
            image_path = Path(temporary) / "image.png"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            Image.new("RGB", (8, 8), color="red").save(image_path)
            attachments = [
                {
                    "id": "single-type-csv",
                    "filename": csv_path.name,
                    "file_path": str(csv_path),
                    "file_type": "csv",
                },
                {
                    "id": "single-type-image",
                    "filename": image_path.name,
                    "file_path": str(image_path),
                    "file_type": "image",
                },
            ]
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=attachments,
                )
            )
            self.db.commit()
            with self.assertRaisesRegex(ValueError, "未允许混合"):
                create_batch_plan(
                    self.db,
                    session=self.session,
                    space_id="default",
                    payload=AgentBatchPlanCreate(
                        attachment_ids=[
                            "single-type-csv",
                            "single-type-image",
                        ],
                        groups=[
                            BatchGroupSpec(
                                data_type_group="tabular_group",
                                template_code="tabular_standard",
                                attachment_ids=["single-type-csv"],
                                target_dataset_id=self.dataset.id,
                            ),
                            BatchGroupSpec(
                                data_type_group="media_group",
                                template_code="media_standard",
                                attachment_ids=["single-type-image"],
                                target_dataset_id=self.dataset.id,
                            ),
                        ],
                    ),
                )

    def test_create_spec_disallowing_mixed_types_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "orders.csv"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            attachment = {
                "id": "disallow-mixed",
                "filename": csv_path.name,
                "file_path": str(csv_path),
                "file_type": "csv",
            }
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=[attachment],
                )
            )
            self.db.commit()
            with self.assertRaisesRegex(ValueError, "不允许混合"):
                create_batch_plan(
                    self.db,
                    session=self.session,
                    space_id="default",
                    payload=AgentBatchPlanCreate(
                        attachment_ids=[attachment["id"]],
                        groups=[
                            BatchGroupSpec(
                                data_type_group="tabular_group",
                                template_code="tabular_standard",
                                attachment_ids=[attachment["id"]],
                                target_dataset_name="混合但禁止",
                                dataset_action="create_dataset",
                                dataset_create_spec={
                                    "name": "混合但禁止",
                                    "data_type": "mixed",
                                    "allow_mixed_data_types": False,
                                },
                            )
                        ],
                    ),
                )

    def test_target_dataset_type_mismatch_is_warned(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "orders.csv"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            attachment = {
                "id": "type-mismatch",
                "filename": csv_path.name,
                "file_path": str(csv_path),
                "file_type": "csv",
            }
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=[attachment],
                )
            )
            self.db.commit()
            plan = create_batch_plan(
                self.db,
                session=self.session,
                space_id="default",
                payload=AgentBatchPlanCreate(
                    attachment_ids=[attachment["id"]],
                    groups=[
                        BatchGroupSpec(
                            data_type_group="tabular_group",
                            template_code="tabular_standard",
                            attachment_ids=[attachment["id"]],
                            target_dataset_id=self.media_dataset.id,
                        )
                    ],
                ),
            )

        self.assertTrue(
            any(
                "目标数据集" in warning and "可能不兼容" in warning
                for warning in plan.warnings
            )
        )

    def test_create_dataset_spec_preserves_mixed_and_rejects_incompatible_type(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            csv_path = Path(temporary) / "orders.csv"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            attachment = {
                "id": "create-spec-type",
                "filename": csv_path.name,
                "file_path": str(csv_path),
                "file_type": "csv",
            }
            self.db.add(
                AgentMessage(
                    session_id=self.session.id,
                    role="user",
                    attachments=[attachment],
                )
            )
            self.db.commit()

            def payload(data_type: str) -> AgentBatchPlanCreate:
                return AgentBatchPlanCreate(
                    attachment_ids=[attachment["id"]],
                    groups=[
                        BatchGroupSpec(
                            data_type_group="tabular_group",
                            template_code="tabular_standard",
                            attachment_ids=[attachment["id"]],
                            target_dataset_name="新表格资料",
                            dataset_action="create_dataset",
                            dataset_create_spec={
                                "name": "新表格资料",
                                "data_type": data_type,
                                "upsert_keys": [],
                            },
                        )
                    ],
                )

            mixed = create_batch_plan(
                self.db,
                session=self.session,
                space_id="default",
                payload=payload("mixed"),
            )
            self.assertEqual(
                mixed.groups[0].dataset_create_spec["data_type"],
                "mixed",
            )
            self.assertTrue(
                mixed.groups[0].dataset_create_spec[
                    "allow_mixed_data_types"
                ]
            )
            self.assertTrue(
                mixed.groups[0].dataset_create_spec[
                    "planned_physical_table"
                ].startswith("di_records_")
            )
            with self.assertRaisesRegex(ValueError, "不能创建类型"):
                create_batch_plan(
                    self.db,
                    session=self.session,
                    space_id="default",
                    payload=payload("media"),
                )

    def test_dataset_creation_failure_marks_dependent_items_failed(self) -> None:
        plan = AgentBatchPlan(
            id=new_id(),
            session_id=self.session.id,
            data_space_id="default",
            status="approved",
            created_by="alice",
        )
        group = AgentBatchGroup(
            id=new_id(),
            plan_id=plan.id,
            data_type_group="tabular_group",
            file_types=["csv"],
            attachment_ids=["dependency"],
            template_code="tabular_standard",
            target_dataset_name="无法创建的数据集",
            dataset_action="create_dataset",
            dataset_create_spec={
                "name": "无法创建的数据集",
                "data_type": "tabular",
                "upsert_keys": [],
            },
        )
        item = AgentBatchItem(
            id=new_id(),
            plan_id=plan.id,
            group_id=group.id,
            attachment_id="dependency",
            file_path="/tmp/dependency.csv",
            filename="dependency.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_name="无法创建的数据集",
            dataset_action="create_dataset",
            status="queued",
        )
        self.db.add_all([plan, group, item])
        self.db.commit()
        with patch(
            "app.agent_batch_service.create_dataset_record",
            side_effect=ValueError("simulated create failure"),
        ):
            prepared = create_plan_datasets(self.db, plan)
        self.db.expire_all()
        self.assertEqual(prepared.groups[0].status, "failed")
        self.assertEqual(
            self.db.get(AgentBatchItem, item.id).status,
            "failed",
        )
        self.assertEqual(prepared.status, "failed")
        self.assertTrue(
            any("数据集准备失败" in warning for warning in prepared.warnings)
        )

    def test_excel_item_isolates_one_sheet_failure_and_records_all_runs(self) -> None:
        path = PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx"
        attachment = {
            "id": "attachment-excel",
            "sha256": path.read_bytes().hex()[:64],
            "file_path": str(path),
        }
        item = self._plan(attachment, file_type="excel", filename=path.name)
        item.sheet_names = ["站点清单", "观测记录"]
        self.db.commit()
        runs = [
            IngestionRun(
                id=new_id(),
                dataset_id=self.dataset.id,
                template_code="tabular_standard",
                status="queued",
                original_name=path.name,
                file_type="excel",
                source_context={"sheet_name": name},
            )
            for name in item.sheet_names
        ]
        self.db.add_all(runs)
        self.db.commit()
        plans = [
            SimpleNamespace(dataset=self.dataset, run=run, duplicate=False)
            for run in runs
        ]

        def pipeline_side_effect(run_id: str, space_id: str):
            if run_id == runs[0].id:
                raise RuntimeError("simulated sheet failure")
            self._fake_run_pipeline(run_id, space_id)

        with (
            patch("app.database.session_for_space", return_value=self.factory()),
            patch(
                "app.agent_batch_service.prepare_excel_sheet_runs",
                return_value=plans,
            ),
            patch(
                "app.agent_batch_service.run_pipeline",
                side_effect=pipeline_side_effect,
            ),
        ):
            status = _execute_item(item.id, "default")

        self.db.expire_all()
        stored = self.db.get(AgentBatchItem, item.id)
        self.assertEqual(status, "failed")
        self.assertEqual(len(stored.runs), 2)
        self.assertEqual(
            {batch_run.sheet_name for batch_run in stored.runs},
            {"站点清单", "观测记录"},
        )
        self.assertEqual(
            {batch_run.status for batch_run in stored.runs},
            {"failed", "completed"},
        )

    def test_bad_file_failure_does_not_block_a_second_item(self) -> None:
        bad = self._plan(
            {
                "id": "attachment-bad",
                "sha256": "bad",
                "file_path": "/missing/file.csv",
            },
            file_type="csv",
            filename="missing.csv",
        )
        with patch("app.database.session_for_space", return_value=self.factory()):
            status = _execute_item(bad.id, "default")
        self.db.expire_all()
        self.assertEqual(status, "failed")
        self.assertEqual(self.db.get(AgentBatchItem, bad.id).status, "failed")
        with tempfile.TemporaryDirectory() as temporary:
            good_path = Path(temporary) / "good.csv"
            good_path.write_text("id,name\n1,good\n", encoding="utf-8")
            good = self._plan(
                {
                    "id": "attachment-good",
                    "sha256": "good",
                    "file_path": str(good_path),
                },
                file_type="csv",
                filename="good.csv",
            )

            def fake_create(db: Session, **kwargs):
                run = IngestionRun(
                    id=new_id(),
                    dataset_id=kwargs["dataset_id"],
                    template_code=kwargs["template_code"],
                    status="queued",
                    original_name=kwargs["filename"],
                    file_type="csv",
                    fingerprint="good",
                )
                db.add(run)
                db.commit()
                return run

            with (
                patch("app.database.session_for_space", return_value=self.factory()),
                patch(
                    "app.agent_batch_service.create_ingestion_run",
                    side_effect=fake_create,
                ),
                patch(
                    "app.agent_batch_service.find_duplicate_ingestion_run",
                    return_value=None,
                ),
                patch(
                    "app.agent_batch_service.run_pipeline",
                    side_effect=self._fake_run_pipeline,
                ),
            ):
                good_status = _execute_item(good.id, "default")
        self.assertEqual(good_status, "completed")

    def test_restart_recovery_recomputes_summary_and_allows_retry(self) -> None:
        completed = self._plan(
            {
                "id": "restart-completed",
                "sha256": "1",
                "file_path": "/missing/completed.csv",
            },
            file_type="csv",
            filename="completed.csv",
        )
        plan = self.db.get(AgentBatchPlan, completed.plan_id)
        interrupted = AgentBatchItem(
            id=new_id(),
            plan_id=plan.id,
            group_id=completed.group_id,
            attachment_id="restart-interrupted",
            file_path="/missing/interrupted.csv",
            filename="interrupted.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            status="running",
        )
        completed.status = "completed"
        plan.status = "running"
        plan.summary = {"failed": 0, "running": 1}
        self.db.add(interrupted)
        self.db.commit()

        self.assertEqual(recover_interrupted_batch_plans(self.db), 1)

        self.db.expire_all()
        recovered = self.db.get(AgentBatchPlan, plan.id)
        self.assertEqual(recovered.status, "failed")
        self.assertEqual(
            self.db.get(AgentBatchItem, interrupted.id).status,
            "failed",
        )
        self.assertEqual(recovered.summary["failed"], 1)
        self.assertEqual(recovered.summary["completed"], 1)
        self.assertEqual(recovered.summary["running"], 0)
        self.assertEqual(recovered.summary["remaining"], 0)

        with patch(
            "app.agent_batch_service.execute_batch_plan",
            side_effect=lambda _db, target: target,
        ):
            retry_batch_items(self.db, recovered, [interrupted.id])
        self.assertEqual(
            self.db.get(AgentBatchItem, interrupted.id).status,
            "queued",
        )

    def test_cancel_only_cancels_queued_items(self) -> None:
        first = self._plan(
            {"id": "first", "sha256": "1", "file_path": "/missing/first.csv"},
            file_type="csv",
            filename="first.csv",
        )
        plan = self.db.get(AgentBatchPlan, first.plan_id)
        second = AgentBatchItem(
            id=new_id(),
            plan_id=first.plan_id,
            group_id=first.group_id,
            attachment_id="second",
            file_path="/missing/second.csv",
            filename="second.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            status="failed",
        )
        self.db.add(second)
        first.status = "queued"
        plan.status = "running"
        self.db.commit()

        cancelled = cancel_batch_plan(self.db, plan)

        self.db.expire_all()
        self.assertEqual(cancelled.status, "cancelled")
        self.assertEqual(
            self.db.get(AgentBatchItem, first.id).status,
            "cancelled",
        )
        self.assertEqual(
            self.db.get(AgentBatchItem, second.id).status,
            "failed",
        )

    def test_orphan_excel_sheet_dataset_is_not_targetable(self) -> None:
        parent = Dataset(
            id="target-parent",
            name="可入库父数据集",
            slug="target-parent",
            data_type="tabular",
        )
        orphan = Dataset(
            id="orphan-sheet",
            name="孤儿 Sheet",
            slug="orphan-sheet",
            data_type="tabular",
            source_metadata={
                "kind": "excel_sheet",
                "base_dataset_id": "missing-parent",
                "sheet_name": "Sheet1",
            },
        )
        descendant = Dataset(
            id="orphan-descendant",
            name="孤儿 Sheet 子级",
            slug="orphan-descendant",
            data_type="tabular",
            source_metadata={
                "kind": "excel_sheet",
                "base_dataset_id": orphan.id,
                "sheet_name": "Sheet2",
            },
        )
        self.db.add_all([parent, orphan, descendant])
        self.db.commit()

        allowed_ids = targetable_dataset_ids(self.db)
        self.assertIn(parent.id, allowed_ids)
        self.assertNotIn(orphan.id, allowed_ids)
        self.assertNotIn(descendant.id, allowed_ids)
        resolved = resolve_dataset_reference(
            self.db,
            orphan.name,
            targetable_only=True,
        )
        self.assertEqual(resolved["status"], "invalid")
        self.assertIn("孤儿", resolved["reason"])

    def test_retry_summary_does_not_reuse_duplicate_item_row_counts(self) -> None:
        plan = AgentBatchPlan(
            id=new_id(),
            session_id=self.session.id,
            data_space_id="default",
            status="completed",
            created_by="alice",
        )
        completed = AgentBatchItem(
            id=new_id(),
            plan_id=plan.id,
            group_id=new_id(),
            attachment_id="completed",
            filename="completed.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            status="completed",
        )
        duplicate = AgentBatchItem(
            id=new_id(),
            plan_id=plan.id,
            group_id=completed.group_id,
            attachment_id="duplicate",
            filename="duplicate.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            status="duplicate",
        )
        run = IngestionRun(
            id=new_id(),
            dataset_id=self.dataset.id,
            template_code="tabular_standard",
            status="success",
            original_name="completed.csv",
            file_type="csv",
            inserted_count=3,
        )
        self.db.add_all([plan, completed, duplicate, run])
        self.db.flush()
        self.db.add_all(
            [
                AgentBatchRun(
                    id=new_id(),
                    item_id=completed.id,
                    run_id=run.id,
                    dataset_id=self.dataset.id,
                    status="completed",
                    inserted_count=3,
                ),
                AgentBatchRun(
                    id=new_id(),
                    item_id=duplicate.id,
                    run_id=run.id,
                    dataset_id=self.dataset.id,
                    status="completed",
                    inserted_count=3,
                ),
            ]
        )
        self.db.commit()
        self.db.expire_all()
        stored = self.db.get(AgentBatchPlan, plan.id)

        _refresh_plan_summary(stored)

        self.assertEqual(stored.summary["inserted_count"], 3)
        self.assertEqual(stored.summary["run_count"], 1)
        self.assertEqual(stored.summary["duplicate"], 1)

    def test_missing_plan_returns_http_404(self) -> None:
        with self.assertRaises(HTTPException) as caught:
            _owned_plan(self._request(), self.db, "does-not-exist")
        self.assertEqual(caught.exception.status_code, 404)
        self.assertEqual(caught.exception.detail, "批次计划不存在")

    def test_dataset_preparation_failure_returns_http_409(self) -> None:
        failed = SimpleNamespace(
            status="failed",
            warnings=["tabular_group 数据集准备失败：同名数据集已存在"],
        )
        with (
            patch("app.agent_batch_api._owned_plan", return_value=failed),
            patch(
                "app.agent_batch_api.create_plan_datasets",
                return_value=failed,
            ),
        ):
            with self.assertRaises(HTTPException) as caught:
                create_plan_dataset_records(
                    "plan-failed",
                    self._request(),
                    self.db,
                )
        self.assertEqual(caught.exception.status_code, 409)
        self.assertIn("批次数据集准备失败", caught.exception.detail)

    def test_retry_only_requeues_requested_failed_items(self) -> None:
        first = self._plan(
            {"id": "first-retry", "sha256": "1", "file_path": "/missing/1.csv"},
            file_type="csv",
            filename="1.csv",
        )
        plan = self.db.get(AgentBatchPlan, first.plan_id)
        second = AgentBatchItem(
            id=new_id(),
            plan_id=first.plan_id,
            group_id=first.group_id,
            attachment_id="second-retry",
            file_path="/missing/2.csv",
            filename="2.csv",
            file_type="csv",
            template_code="tabular_standard",
            target_dataset_id=self.dataset.id,
            target_dataset_name=self.dataset.name,
            status="failed",
        )
        first.status = "failed"
        group = self.db.get(AgentBatchGroup, first.group_id)
        assert group is not None
        group.status = "failed"
        plan.warnings = [
            "tabular_group 数据集准备失败：ValueError: 同名数据集已存在",
            "保留其他提示",
        ]
        self.db.add(second)
        self.db.commit()

        with patch(
            "app.agent_batch_service.execute_batch_plan",
            side_effect=lambda _db, target: target,
        ):
            retry_batch_items(self.db, plan, [first.id])

        self.db.expire_all()
        self.assertEqual(
            self.db.get(AgentBatchItem, first.id).status,
            "queued",
        )
        self.assertEqual(
            self.db.get(AgentBatchItem, second.id).status,
            "failed",
        )
        self.assertEqual(
            plan.warnings,
            ["保留其他提示"],
        )
        self.assertEqual(
            self.db.get(AgentBatchGroup, first.group_id).status,
            "approved",
        )
