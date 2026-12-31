# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import io
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from zipfile import ZIP_DEFLATED, ZipFile

from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.data_asset_api import router
from app.data_asset_batch_service import (
    cancel_no_agent_task,
    prepare_resume_no_agent_task,
)
from app.database import get_db
from app.models import Base, Dataset, DatasetTable, IngestionRun
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.adapter_rules import adapter_rule_example, compile_adapter_rule
from app.report_graph.models import (
    ExtractionRun,
    Report,
    ReportAcl,
    ReportGraphCollection,
    ReportVersion,
)
from app.report_graph.security import Viewer
from app.report_graph.service import process_extraction_run
from app.report_graph.rules import create_rule_profile
from app.report_graph.structured_rules import (
    STRUCTURED_RULE_EXAMPLE_YAML,
    compile_structured_rule,
    structured_rule_metadata,
)
from app.storage import storage


SPACE_ID = "asset-space"


def _zip_bytes(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class DataAssetApiTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()

        dataset = Dataset(
            name="舰船基础数据",
            slug="vessel-base",
            description="结构化舰船记录",
            data_type="tabular",
            target_table="vessel_base",
            physical_table="vessel_base",
            record_count=12,
        )
        collection = ReportGraphCollection(
            id="graph-main",
            space_id=SPACE_ID,
            name="海空情报图谱",
            description="报文实体关系",
            status="active",
            is_default=True,
        )
        self.db.add_all([dataset, collection])
        self.db.flush()

        ingestion = IngestionRun(
            dataset_id=dataset.id,
            template_code="tabular_standard",
            status="success",
            original_name="vessels.csv",
            source_object="vessels.csv",
            source_context={"owner_subject": "analyst"},
            inserted_count=12,
        )
        report = Report(
            id="report-main",
            space_id=SPACE_ID,
            graph_id=collection.id,
            title="东海方向情况通报",
            parse_status="success",
            owner_subject="analyst",
        )
        self.db.add_all([ingestion, report])
        self.db.flush()
        version = ReportVersion(
            report_id=report.id,
            version_number=1,
            original_name="report.txt",
            file_fingerprint="fingerprint",
        )
        self.db.add(version)
        self.db.flush()
        report.current_version_id = version.id
        extraction = ExtractionRun(
            id="extraction-main",
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=version.id,
            dedupe_key="extraction-key",
            status="success_with_warnings",
            current_stage="review",
            counts={"entities": 4, "relations": 3, "events": 1},
            stage_status={
                "rule_profile": {
                    "source": "default",
                    "version": "report-graph-default-rules-v5",
                }
            },
        )
        self.db.add(extraction)
        # This fixture represents an existing report extraction result. Creation
        # itself starts at version 0; the first completed result creates v1.
        collection.current_version_number = 1
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def client(
        self,
        *,
        subject: str = "",
        is_admin: bool = False,
    ) -> TestClient:
        app = FastAPI()

        @app.middleware("http")
        async def set_space(request, call_next):
            request.state.data_space_id = SPACE_ID
            if subject:
                request.state.caller = SimpleNamespace(
                    subject=subject,
                    is_admin=is_admin,
                    access_token="token",
                )
            return await call_next(request)

        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        return TestClient(app)

    def test_aggregates_dataset_and_report_graph_assets_without_merging_tables(
        self,
    ) -> None:
        with patch(
            "app.data_asset_api.resolve_data_space",
            return_value=SimpleNamespace(
                id=SPACE_ID,
                name="资产测试空间",
                database_label="sqlite:///test.db",
            ),
        ):
            response = self.client().get("/api/data-assets")

        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["total"], 2)
        by_type = {item["asset_type"]: item for item in body["items"]}
        self.assertEqual(by_type["dataset"]["metrics"]["records"], 12)
        self.assertEqual(
            by_type["report_graph_collection"]["metrics"]["reports"],
            1,
        )
        self.assertFalse(by_type["report_graph_collection"]["can_delete"])
        self.assertFalse(by_type["report_graph_collection"]["can_restore"])
        self.assertEqual(
            by_type["report_graph_collection"]["current_version_number"], 1
        )
        self.assertEqual(
            by_type["dataset"]["id"],
            by_type["dataset"]["asset_key"].split(":", 1)[1],
        )

    def test_data_assets_include_soft_deleted_graph_collections_on_request(
        self,
    ) -> None:
        collection = self.db.get(ReportGraphCollection, "graph-main")
        assert collection is not None
        collection.status = "deleted"
        collection.lifecycle_status = "deleted"
        collection.current_version_number = 2
        collection.is_default = False
        self.db.commit()

        with patch(
            "app.data_asset_api.resolve_data_space",
            return_value=SimpleNamespace(
                id=SPACE_ID,
                name="资产测试空间",
                database_label="sqlite:///test.db",
            ),
        ):
            hidden = self.client().get("/api/data-assets")
            visible = self.client().get(
                "/api/data-assets",
                params={"include_deleted": "true"},
            )

        self.assertEqual(hidden.status_code, 200, hidden.text)
        self.assertNotIn(
            "report_graph_collection",
            {item["asset_type"] for item in hidden.json()["items"]},
        )
        self.assertEqual(visible.status_code, 200, visible.text)
        by_type = {item["asset_type"]: item for item in visible.json()["items"]}
        graph = by_type["report_graph_collection"]
        self.assertEqual(graph["status"], "deleted")
        self.assertTrue(graph["can_restore"])
        self.assertEqual(graph["current_version_number"], 2)

    def test_hides_legacy_alias_dataset_from_assets(self) -> None:
        parent = Dataset(
            name="Excel 父数据集",
            slug="excel-parent-assets",
            description="多 Sheet 入库",
            data_type="tabular",
            target_table="excel_parent_assets",
            physical_table="excel_parent_records",
            record_count=19,
        )
        self.db.add(parent)
        self.db.flush()
        child = Dataset(
            name="Excel 父数据集 / Orders",
            slug="excel-child-assets",
            description="旧 Sheet 派生数据集",
            data_type="tabular",
            target_table="orders",
            source_metadata={
                "kind": "excel_sheet",
                "base_dataset_id": parent.id,
                "sheet_name": "Orders",
            },
        )
        self.db.add(child)
        self.db.flush()
        self.db.add(
            DatasetTable(
                dataset_id=parent.id,
                display_name="Orders",
                slug="orders",
                is_default=False,
                physical_table="excel_child_orders_records",
                legacy_dataset_id=child.id,
                record_count=7,
            )
        )
        self.db.commit()

        with patch(
            "app.data_asset_api.resolve_data_space",
            return_value=SimpleNamespace(
                id=SPACE_ID,
                name="资产测试空间",
                database_label="sqlite:///test.db",
            ),
        ):
            response = self.client().get(
                "/api/data-assets",
                params={"asset_type": "dataset"},
            )

        self.assertEqual(response.status_code, 200, response.text)
        assets = {item["id"]: item for item in response.json()["items"]}
        self.assertIn(parent.id, assets)
        self.assertNotIn(child.id, assets)
        self.assertEqual(assets[parent.id]["metrics"]["records"], 19)

    def test_exposes_unified_ingestion_and_report_extraction_tasks(self) -> None:
        response = self.client().get("/api/data-assets/tasks")

        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["total"], 2)
        by_type = {item["task_type"]: item for item in body["items"]}
        self.assertEqual(by_type["ingestion"]["counts"]["inserted"], 12)
        self.assertEqual(by_type["report_extraction"]["asset_id"], "graph-main")
        self.assertEqual(by_type["report_extraction"]["rule_source"], "default")
        self.assertEqual(
            by_type["report_extraction"]["counts"]["entities"],
            4,
        )
        self.assertEqual(by_type["report_extraction"]["execution_mode"], "agent")

        filtered = self.client().get(
            "/api/data-assets/tasks",
            params={"task_type": "report_extraction"},
        )
        self.assertEqual(filtered.status_code, 200, filtered.text)
        self.assertEqual(filtered.json()["total"], 1)
        self.assertEqual(filtered.json()["items"][0]["task_type"], "report_extraction")
        self.assertEqual(filtered.json()["items"][0]["owner_subject"], "analyst")

    def test_failed_agent_task_exposes_individual_retry(self) -> None:
        report = self.db.get(Report, "report-main")
        assert report is not None
        self.db.add(
            ExtractionRun(
                id="agent-failed-extraction",
                space_id=SPACE_ID,
                report_id=report.id,
                report_version_id=report.current_version_id,
                dedupe_key="agent-failed-dedupe",
                status="failed",
                current_stage="model_extract",
                model_version="qwen3.8-27b",
                error_message="model unavailable",
            )
        )
        self.db.commit()

        response = self.client().get(
            "/api/data-assets/tasks",
            params={"task_type": "report_extraction", "status": "failed"},
        )

        self.assertEqual(response.status_code, 200, response.text)
        item = response.json()["items"][0]
        self.assertEqual(item["id"], "agent-failed-extraction")
        self.assertEqual(item["execution_mode"], "agent")
        self.assertTrue(item["can_requeue"])

    def test_unified_task_list_hides_reports_blocked_by_acl(self) -> None:
        hidden_report = Report(
            id="hidden-report",
            space_id=SPACE_ID,
            graph_id="graph-main",
            title="隐藏任务报文",
            parse_status="success",
            owner_subject="another-user",
        )
        self.db.add(hidden_report)
        self.db.flush()
        hidden_version = ReportVersion(
            report_id=hidden_report.id,
            version_number=1,
            original_name="hidden.txt",
            file_fingerprint="hidden-task-fingerprint",
        )
        self.db.add(hidden_version)
        self.db.flush()
        hidden_report.current_version_id = hidden_version.id
        self.db.add(
            ExtractionRun(
                id="hidden-extraction",
                space_id=SPACE_ID,
                report_id=hidden_report.id,
                report_version_id=hidden_version.id,
                dedupe_key="hidden-extraction-key",
                status="success",
                current_stage="verify",
            )
        )
        self.db.add(
            ReportAcl(
                space_id=SPACE_ID,
                report_id=hidden_report.id,
                subject="viewer-user",
                can_view=False,
                can_review=False,
                can_export=False,
            )
        )
        self.db.commit()

        response = self.client(subject="viewer-user").get(
            "/api/data-assets/tasks",
            params={"task_type": "report_extraction", "page_size": 200},
        )

        self.assertEqual(response.status_code, 200, response.text)
        returned_ids = {item["id"] for item in response.json()["items"]}
        self.assertIn("extraction-main", returned_ids)
        self.assertNotIn("hidden-extraction", returned_ids)

    def test_assets_and_tasks_use_database_level_pagination(self) -> None:
        base_time = datetime(2026, 12, 9, tzinfo=UTC)
        dataset = self.db.query(Dataset).first()
        collection = self.db.get(ReportGraphCollection, "graph-main")
        assert dataset is not None
        assert collection is not None
        for index in range(4):
            extra = Dataset(
                name=f"分页数据集 {index}",
                slug=f"paged-dataset-{index}",
                description="paging",
                data_type="tabular",
                target_table=f"paged_{index}",
                record_count=index,
            )
            self.db.add(extra)
            self.db.flush()
            self.db.add(
                IngestionRun(
                    dataset_id=extra.id,
                    template_code="tabular_standard",
                    status="success",
                    original_name=f"paged-{index}.csv",
                    source_object=f"paged-{index}.csv",
                    created_at=base_time + timedelta(seconds=index),
                )
            )
            report = Report(
                id=f"paged-report-{index}",
                space_id=SPACE_ID,
                graph_id=collection.id,
                title=f"分页报文 {index}",
                file_fingerprint=f"paged-report-fingerprint-{index}",
                parse_status="success",
            )
            self.db.add(report)
            self.db.flush()
            version = ReportVersion(
                report_id=report.id,
                version_number=1,
                original_name=f"paged-report-{index}.txt",
                file_fingerprint=f"paged-fingerprint-{index}",
            )
            self.db.add(version)
            self.db.flush()
            self.db.add(
                ExtractionRun(
                    id=f"paged-run-{index}",
                    space_id=SPACE_ID,
                    report_id=report.id,
                    report_version_id=version.id,
                    dedupe_key=f"paged-key-{index}",
                    status="success",
                    current_stage="verify",
                    created_at=base_time + timedelta(seconds=index + 10),
                )
            )
        self.db.commit()

        with patch(
            "app.data_asset_api.resolve_data_space",
            return_value=SimpleNamespace(
                id=SPACE_ID,
                name="资产测试空间",
                database_label="sqlite:///test.db",
            ),
        ):
            assets_response = self.client().get(
                "/api/data-assets",
                params={"page": 2, "page_size": 2},
            )
            tasks_response = self.client().get(
                "/api/data-assets/tasks",
                params={"page": 2, "page_size": 3},
            )

        self.assertEqual(assets_response.status_code, 200, assets_response.text)
        assets_body = assets_response.json()
        self.assertEqual(assets_body["total"], 6)
        self.assertEqual(assets_body["page"], 2)
        self.assertEqual(len(assets_body["items"]), 2)

        self.assertEqual(tasks_response.status_code, 200, tasks_response.text)
        tasks_body = tasks_response.json()
        self.assertEqual(tasks_body["total"], 10)
        self.assertEqual(tasks_body["page"], 2)
        self.assertEqual(len(tasks_body["items"]), 3)
        self.assertEqual(tasks_body["queue"]["max_report_batch_files"], 20)

    def test_report_batch_rejects_more_than_batch_limit(self) -> None:
        with patch("app.data_asset_api.MAX_REPORT_BATCH_FILES", 2):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={"graph_id": "graph-main"},
                files=[
                    ("files", ("one.txt", b"one", "text/plain")),
                    ("files", ("two.txt", b"two", "text/plain")),
                    ("files", ("three.txt", b"three", "text/plain")),
                ],
            )

        self.assertEqual(response.status_code, 413, response.text)

    def test_report_batch_submits_bounded_worker_tasks(self) -> None:
        created = [
            SimpleNamespace(
                report=SimpleNamespace(id=f"report-{index}", graph_id="graph-main"),
                run=SimpleNamespace(
                    id=f"run-{index}",
                    timezone="Asia/Shanghai",
                    stage_status={},
                ),
                reused=False,
            )
            for index in range(2)
        ]
        with (
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.create_no_agent_report_run",
                new=AsyncMock(side_effect=created),
            ),
            patch("app.data_asset_api.submit_tracked_report_extraction") as submit,
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={"graph_id": "graph-main"},
                files=[
                    ("files", ("one.txt", b"one", "text/plain")),
                    ("files", ("two.txt", b"two", "text/plain")),
                ],
            )

        self.assertEqual(response.status_code, 202, response.text)
        body = response.json()
        self.assertEqual(body["status"], "accepted")
        self.assertEqual(len(body["items"]), 2)
        self.assertEqual(submit.call_count, 2)

    def test_report_batch_accepts_shooting_bulletins_and_annotated_images(
        self,
    ) -> None:
        created = [
            SimpleNamespace(
                report=SimpleNamespace(id=f"report-{index}", graph_id="graph-main"),
                run=SimpleNamespace(
                    id=f"run-{index}",
                    timezone="Asia/Shanghai",
                    stage_status={},
                ),
                reused=False,
            )
            for index in range(4)
        ]
        zip_content = _zip_bytes(
            {
                "notice.csv": (
                    b"Announce,Unit,Date,Start,End\n"
                    b"exercise,navy,2026-12-01,000000,090000\n"
                )
            }
        )
        with (
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.create_no_agent_report_run",
                new=AsyncMock(side_effect=created),
            ),
            patch("app.data_asset_api.submit_tracked_report_extraction"),
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={
                    "graph_id": "graph-main",
                    "table_type": "shooting_bulletin",
                },
                files=[
                    ("files", ("notice.csv", b"Announce,Unit\n", "text/csv")),
                    (
                        "files",
                        (
                            "notice.xlsx",
                            b"PK",
                            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        ),
                    ),
                    (
                        "files",
                        (
                            "=?utf-8?B?5bCE5Ye75YWs5ZGK5Y6f5aeL5pWw5o2uLnppcA==?=",
                            zip_content,
                            "application/zip",
                        ),
                    ),
                    ("files", ("situation.png", b"\x89PNG", "image/png")),
                ],
            )

        self.assertEqual(response.status_code, 202, response.text)
        body = response.json()
        self.assertEqual(body["status"], "accepted")
        self.assertEqual([item["status"] for item in body["items"]], ["accepted"] * 4)
        self.assertEqual(body["items"][2]["filename"], "射击公告原始数据.zip")

    def test_report_batch_supports_per_item_rules_and_table_types(self) -> None:
        doc_pack = compile_structured_rule(
            STRUCTURED_RULE_EXAMPLE_YAML,
            file_name="doc-rule.yaml",
        )
        doc_profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name=doc_pack.name,
            file_name="doc-rule.yaml",
            media_type="application/yaml",
            content=doc_pack.canonical_content,
            created_by="analyst",
            metadata_json=structured_rule_metadata(doc_pack),
        )
        shooting_example = adapter_rule_example(
            "shooting_bulletin",
            "yaml",
            mode="no_agent",
        )
        shooting_compiled = compile_adapter_rule(shooting_example["content"])
        shooting_profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="自定义射击公告规则",
            file_name=shooting_example["filename"],
            media_type="application/yaml",
            content=shooting_compiled.normalized_content,
            created_by="analyst",
            metadata_json=shooting_compiled.metadata,
        )
        self.db.commit()
        created = [
            SimpleNamespace(
                report=SimpleNamespace(id=f"per-item-report-{index}", graph_id="graph-main"),
                run=SimpleNamespace(
                    id=f"per-item-run-{index}",
                    timezone="Asia/Shanghai",
                    stage_status={},
                ),
                reused=False,
            )
            for index in range(1, 4)
        ]
        with (
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.create_no_agent_report_run",
                new=AsyncMock(side_effect=created),
            ) as create_run,
            patch("app.data_asset_api.submit_tracked_report_extraction"),
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={
                    "graph_id": "graph-main",
                    "item_assignments": json.dumps(
                        [
                            {
                                "index": 1,
                                "rule_profile_id": doc_profile.id,
                                "table_type": "",
                            },
                            {
                                "index": 2,
                                "rule_profile_id": shooting_profile.id,
                                "table_type": "shooting_bulletin",
                            },
                        ]
                    ),
                },
                files=[
                    ("files", ("report.txt", b"test report", "text/plain")),
                    ("files", ("bulletin.csv", b"test bulletin", "text/csv")),
                    ("files", ("situation.png", b"\x89PNG", "image/png")),
                ],
            )

        self.assertEqual(response.status_code, 202, response.text)
        body = response.json()
        self.assertEqual(body["status"], "accepted")
        self.assertNotIn("rule", body)
        self.assertEqual(len(body["items"]), 3)
        self.assertEqual(body["items"][0]["rule"]["profile_id"], doc_profile.id)
        self.assertEqual(body["items"][0]["rule"]["table_type"], "")
        self.assertEqual(
            body["items"][1]["rule"]["profile_id"],
            shooting_profile.id,
        )
        self.assertEqual(
            body["items"][1]["rule"]["table_type"],
            "shooting_bulletin",
        )
        self.assertEqual(body["items"][2]["rule"]["source"], "default")
        self.assertEqual(body["items"][2]["rule"]["profile_id"], "")

        calls = create_run.await_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0].kwargs["rule_profile_id"], doc_profile.id)
        self.assertEqual(calls[0].kwargs["table_type"], "")
        self.assertEqual(calls[1].kwargs["rule_profile_id"], shooting_profile.id)
        self.assertEqual(calls[1].kwargs["table_type"], "shooting_bulletin")
        self.assertEqual(calls[2].kwargs["rule_profile_id"], "")
        self.assertEqual(calls[2].kwargs["table_type"], "")

    def test_no_agent_batch_rejects_mixed_zip_before_creating_run(self) -> None:
        mixed = _zip_bytes(
            {
                "notice.csv": b"Date,Start,End\n2026-12-01,000000,090000\n",
                "frame.png": b"not-an-image",
            }
        )
        with (
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.create_no_agent_report_run",
                new=AsyncMock(),
            ) as create_run,
            patch("app.data_asset_api.submit_tracked_report_extraction"),
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={"graph_id": "graph-main"},
                files=[
                    (
                        "files",
                        ("mixed.zip", mixed, "application/zip"),
                    ),
                ],
            )

        self.assertEqual(response.status_code, 202, response.text)
        body = response.json()
        self.assertEqual(body["status"], "partial")
        self.assertEqual(body["items"][0]["status"], "failed")
        self.assertIn("混合类型 ZIP", body["items"][0]["error"])
        create_run.assert_not_awaited()

    def test_no_agent_batch_endpoint_creates_visible_extraction_task(self) -> None:
        stored: dict[str, bytes] = {}

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://asset-{len(stored) + 1}"
            stored[uri] = content
            return uri

        def run_inline(_function, **kwargs):
            return process_extraction_run(
                self.db,
                run_id=kwargs["run_id"],
                space_id=kwargs["space_id"],
                timezone=kwargs["timezone"],
            )

        content = (
            "2026年12月3日凌晨，东海舰队下辖第3驱逐舰支队，驻泊在宁波基地。"
        ).encode("utf-8")
        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: stored[uri],
            ),
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.submit_tracked_report_extraction",
                side_effect=run_inline,
            ),
            patch(
                "app.data_asset_api.resolve_data_space",
                return_value=SimpleNamespace(
                    id=SPACE_ID,
                    name="资产测试空间",
                    database_label="sqlite:///test.db",
                ),
            ),
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={"graph_id": "graph-main"},
                files=[("files", ("report.txt", content, "text/plain"))],
            )
            tasks_response = self.client().get("/api/data-assets/tasks")
            assets_response = self.client().get("/api/data-assets")

        self.assertEqual(response.status_code, 202, response.text)
        run_id = response.json()["items"][0]["run_id"]
        self.db.expire_all()
        run = self.db.get(ExtractionRun, run_id)
        self.assertIsNotNone(run)
        self.assertIn(run.status, {"success", "success_with_warnings"})
        self.assertEqual(run.stage_status["rule_profile"]["source"], "default")

        self.assertEqual(tasks_response.status_code, 200, tasks_response.text)
        tasks = tasks_response.json()["items"]
        self.assertTrue(any(item["id"] == run_id for item in tasks))

        self.assertEqual(assets_response.status_code, 200, assets_response.text)
        graph_asset = next(
            item
            for item in assets_response.json()["items"]
            if item["asset_type"] == "report_graph_collection"
        )
        self.assertGreaterEqual(graph_asset["metrics"]["reports"], 1)

    def test_no_agent_batch_uses_explicit_structured_rule(self) -> None:
        stored: dict[str, bytes] = {}
        rule_payload = {
            "schema_version": "1",
            "name": "测试舰艇规则",
            "application_mode": "replace",
            "entity_rules": [
                {
                    "id": "ship",
                    "entity_type": "Equipment",
                    "canonical": "{value}",
                    "terms": ["临海舰"],
                },
                {
                    "id": "port",
                    "entity_type": "Facility",
                    "canonical": "{value}",
                    "terms": ["青龙港"],
                },
            ],
            "relation_rules": [
                {
                    "id": "transit",
                    "predicate": "驶往",
                    "patterns": [r"(?P<subject>临海舰)驶往(?P<object>青龙港)"],
                    "subject_types": ["Equipment"],
                    "object_types": ["Facility"],
                }
            ],
            "event_rules": [
                {
                    "id": "move",
                    "event_type": "舰艇机动",
                    "triggers": ["驶往"],
                    "participant_types": ["Equipment"],
                    "location_types": ["Facility"],
                }
            ],
        }
        pack = compile_structured_rule(
            json.dumps(rule_payload, ensure_ascii=False),
            file_name="structured.json",
        )
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name=pack.name,
            file_name="structured.json",
            media_type="application/json",
            content=pack.canonical_content,
            created_by="analyst",
            metadata_json=structured_rule_metadata(pack),
        )
        self.db.commit()

        def save_bytes(_kind, _run_id, _filename, content):
            uri = f"memory://structured-{len(stored) + 1}"
            stored[uri] = content
            return uri

        def run_inline(_function, **kwargs):
            return process_extraction_run(
                self.db,
                run_id=kwargs["run_id"],
                space_id=kwargs["space_id"],
                timezone=kwargs["timezone"],
            )

        content = "2026年12月3日09时15分，临海舰驶往青龙港。".encode("utf-8")
        with (
            patch.object(storage, "save_bytes", side_effect=save_bytes),
            patch.object(
                storage,
                "read_bytes",
                side_effect=lambda uri: stored[uri],
            ),
            patch(
                "app.data_asset_api.viewer_from_request",
                return_value=Viewer(subject="analyst", is_admin=True),
            ),
            patch(
                "app.data_asset_api.submit_tracked_report_extraction",
                side_effect=run_inline,
            ),
            patch(
                "app.data_asset_api.resolve_data_space",
                return_value=SimpleNamespace(
                    id=SPACE_ID,
                    name="资产测试空间",
                    database_label="sqlite:///test.db",
                ),
            ),
        ):
            response = self.client().post(
                "/api/data-assets/report-extraction-batches",
                data={
                    "graph_id": "graph-main",
                    "rule_profile_id": profile.id,
                },
                files=[("files", ("report.txt", content, "text/plain"))],
            )

        self.assertEqual(response.status_code, 202, response.text)
        body = response.json()
        self.assertEqual(body["rule"]["profile_id"], profile.id)
        self.assertEqual(body["rule"]["rule_format"], "structured-v1")
        run_id = body["items"][0]["run_id"]
        self.db.expire_all()
        run = self.db.get(ExtractionRun, run_id)
        self.assertIsNotNone(run)
        self.assertIn(run.status, {"success", "success_with_warnings"})
        self.assertEqual(
            run.stage_status["rule_profile"]["profile_id"],
            profile.id,
        )
        self.assertGreaterEqual(int((run.counts or {}).get("entities", 0)), 2)
        self.assertGreaterEqual(int((run.counts or {}).get("relations", 0)), 1)
        self.assertGreaterEqual(int((run.counts or {}).get("events", 0)), 1)

    def test_no_agent_batch_rejects_natural_language_rule(self) -> None:
        profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="只适用于 Agent 的规则",
            file_name="agent.md",
            media_type="text/markdown",
            content="# 用户规则\n优先识别舰船舷号。",
            created_by="analyst",
            metadata_json={
                "rule_format": "natural_language",
                "no_agent_compatible": False,
            },
        )
        self.db.commit()

        response = self.client().post(
            "/api/data-assets/report-extraction-batches",
            data={
                "graph_id": "graph-main",
                "rule_profile_id": profile.id,
            },
            files=[("files", ("report.txt", b"report", "text/plain"))],
        )

        self.assertEqual(response.status_code, 400, response.text)
        self.assertIn("无 Agent", response.json()["detail"])

    def test_queued_no_agent_task_can_be_cancelled_and_resumed(self) -> None:
        report = self.db.get(Report, "report-main")
        assert report is not None
        run = ExtractionRun(
            id="queued-run",
            space_id=SPACE_ID,
            report_id=report.id,
            report_version_id=report.current_version_id,
            dedupe_key="queued-dedupe",
            status="queued",
            current_stage="queued",
            model_version="rules-report-extractor-v3",
        )
        self.db.add(run)
        self.db.commit()

        cancelled = cancel_no_agent_task(
            self.db,
            space_id=SPACE_ID,
            run_id=run.id,
        )
        self.assertEqual(cancelled.status, "cancelled")
        self.assertIsNotNone(cancelled.finished_at)

        resumed = prepare_resume_no_agent_task(
            self.db,
            space_id=SPACE_ID,
            run_id=run.id,
        )
        self.assertEqual(resumed.status, "queued")
        self.assertEqual(resumed.retry_count, 1)
        self.assertIsNone(resumed.finished_at)


if __name__ == "__main__":
    unittest.main()
