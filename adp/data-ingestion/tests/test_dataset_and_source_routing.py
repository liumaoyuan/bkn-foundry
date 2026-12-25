# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import sqlite3
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine, insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.agent_batch_service import serialize_source_route
from app.data_source_service import prepare_source_config
from app.dataset_naming import normalize_dataset_name
from app.dataset_service import (
    create_dataset_record,
    dataset_name_conflict,
    resolve_dataset_reference,
)
from app.auto_scan import AutoScanScheduler
from app.main import dataset_records, datasets_page
from app.models import AutoScanJob, Base, DataSource, Dataset, DatasetRecord
from app.schemas import DatasetPageOut, SourceRouteSpec
from app.source_routing import (
    create_source_routes,
    inspect_source_catalog,
    plan_source_routes,
    resolve_route,
    route_template_details,
)
from app.structured_profile_service import create_structured_profile


class DatasetNamingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.db = Session(self.engine)
        self.db.add(
            Dataset(
                id="dataset-1",
                name="海军资料",
                slug="navy-data",
                data_type="tabular",
            )
        )
        self.db.add(
            Dataset(
                id="dataset-4",
                name="舰队 资料",
                slug="fleet-data",
                data_type="document",
            )
        )
        self.db.add(
            Dataset(
                id="dataset-2",
                name="ＮＡＶＹ",
                slug="navy",
                data_type="tabular",
            )
        )
        self.db.add(
            Dataset(
                id="dataset-3",
                name="Navy",
                slug="legacy-navy",
                data_type="tabular",
            )
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_normalized_name_rules(self) -> None:
        self.assertEqual(normalize_dataset_name(" 海军   资料 "), "海军 资料")
        self.assertEqual(normalize_dataset_name("ＮＡＶＹ"), "navy")
        self.assertEqual(normalize_dataset_name("Navy"), "navy")

    def test_resolution_order_and_normalized_conflict(self) -> None:
        exact = resolve_dataset_reference(self.db, "海军资料")
        self.assertEqual(exact["status"], "resolved")
        self.assertEqual(exact["dataset"].id, "dataset-1")
        self.assertEqual(exact["match"], "exact_name")
        by_id = resolve_dataset_reference(self.db, "dataset-1")
        self.assertEqual(by_id["match"], "id")
        self.assertEqual(by_id["dataset"].id, "dataset-1")
        normalized = resolve_dataset_reference(self.db, "舰队   资料")
        self.assertEqual(normalized["match"], "normalized_name")
        self.assertEqual(normalized["dataset"].id, "dataset-4")

        conflict = dataset_name_conflict(self.db, " navy ")
        self.assertIsNotNone(conflict)
        self.assertIn(conflict.id, {"dataset-2", "dataset-3"})
        ambiguous = resolve_dataset_reference(self.db, "navy")
        self.assertEqual(ambiguous["status"], "ambiguous")
        self.assertEqual(len(ambiguous["candidates"]), 2)

    def test_create_dataset_rejects_normalized_duplicate_name(self) -> None:
        first = create_dataset_record(
            self.db,
            name="海军  数据",
            data_type="tabular",
        )
        self.assertTrue(first.physical_table)
        with self.assertRaisesRegex(ValueError, "规范化名称"):
            create_dataset_record(
                self.db,
                name=" 海军 数据 ",
                data_type="tabular",
            )

    def test_create_dataset_keeps_distinct_mixed_chinese_names(self) -> None:
        first = create_dataset_record(
            self.db,
            name="海洋观测实测-20261215",
            data_type="tabular",
        )
        second = create_dataset_record(
            self.db,
            name="台湾海洋观测-20261215",
            data_type="tabular",
        )

        self.assertNotEqual(first.slug, second.slug)
        self.assertNotEqual(first.target_table, second.target_table)
        self.assertNotEqual(first.physical_table, second.physical_table)

    def test_create_dataset_keeps_distinct_ascii_names_with_different_punctuation(
        self,
    ) -> None:
        first = create_dataset_record(
            self.db,
            name="Warehouse Data",
            data_type="tabular",
        )
        second = create_dataset_record(
            self.db,
            name="Warehouse-Data",
            data_type="tabular",
        )

        self.assertNotEqual(first.slug, second.slug)
        self.assertNotEqual(first.target_table, second.target_table)

    def test_database_constraint_rejects_normalized_duplicate_name(self) -> None:
        normalized = normalize_dataset_name("Fleet Data")
        self.db.add(
            Dataset(
                id="constraint-1",
                name="Fleet Data",
                name_normalized=normalized,
                slug="fleet-constraint-1",
                data_type="tabular",
            )
        )
        self.db.commit()
        self.db.add(
            Dataset(
                id="constraint-2",
                name="fleet  data",
                name_normalized=normalized,
                slug="fleet-constraint-2",
                data_type="tabular",
            )
        )
        with self.assertRaises(IntegrityError):
            self.db.commit()
        self.db.rollback()

    def test_concurrent_same_name_creates_exactly_one_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "concurrent-datasets.db"
            engine = create_engine(
                f"sqlite+pysqlite:///{database_path.as_posix()}",
                connect_args={"timeout": 30, "check_same_thread": False},
            )
            Base.metadata.create_all(engine)
            barrier = threading.Barrier(2)

            def create() -> tuple[str, str]:
                db = Session(engine)
                try:
                    barrier.wait(timeout=10)
                    dataset = create_dataset_record(
                        db,
                        name=" Concurrent Navy ",
                        data_type="tabular",
                    )
                    return "created", dataset.id
                except ValueError as error:
                    return "conflict", str(error)
                finally:
                    db.close()

            with ThreadPoolExecutor(max_workers=2) as executor:
                results = list(executor.map(lambda _: create(), range(2)))
            verify = Session(engine)
            try:
                datasets = verify.query(Dataset).filter(
                    Dataset.name_normalized
                    == normalize_dataset_name("Concurrent Navy")
                ).all()
                self.assertEqual(len(datasets), 1)
            finally:
                verify.close()
                engine.dispose()
        self.assertEqual(
            sorted(result[0] for result in results),
            ["conflict", "created"],
        )
        self.assertTrue(
            any("规范化名称" in result[1] for result in results)
        )

    def test_dataset_list_is_paginated_for_large_metadata_sets(self) -> None:
        rows = [
            {
                "id": f"bulk-dataset-{index:04d}",
                "name": f"批量数据集 {index:04d}",
                "name_normalized": f"批量数据集 {index:04d}",
                "slug": f"bulk-dataset-{index:04d}",
                "data_type": "tabular",
                "source_metadata": {},
                "record_count": 0,
            }
            for index in range(250)
        ]
        self.db.execute(insert(Dataset), rows)
        self.db.commit()

        page = datasets_page(
            q=None,
            targetable=False,
            page=3,
            page_size=20,
            db=self.db,
        )

        validated = DatasetPageOut.model_validate(page)
        self.assertEqual(validated.page, 3)
        self.assertEqual(validated.page_size, 20)
        self.assertGreaterEqual(validated.total, 250)
        self.assertEqual(len(validated.items), 20)

    def test_record_list_returns_bounded_page_for_5000_rows(self) -> None:
        dataset = Dataset(
            id="large-record-dataset",
            name="大量记录数据集",
            name_normalized="大量记录数据集",
            slug="large-record-dataset",
            data_type="tabular",
            physical_table="",
        )
        self.db.add(dataset)
        self.db.flush()
        self.db.execute(
            insert(DatasetRecord),
            [
                {
                    "id": f"record-{index:05d}",
                    "dataset_id": dataset.id,
                    "run_id": "large-run",
                    "fingerprint": f"fingerprint-{index}",
                    "record_key": str(index),
                    "data_type": "tabular",
                    "payload": {"id": index, "name": f"row-{index}"},
                    "asset_path": "",
                    "source_id": None,
                    "source_object": "",
                    "source_locator": {},
                }
                for index in range(5000)
            ],
        )
        self.db.commit()

        page = dataset_records(
            dataset_id=dataset.id,
            page=200,
            page_size=20,
            q=None,
            run_id=None,
            db=self.db,
        )

        self.assertEqual(page["total"], 5000)
        self.assertEqual(page["page"], 200)
        self.assertEqual(len(page["items"]), 20)


class SourceRoutingTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.db = Session(self.engine)
        self.dataset = Dataset(
            id="tabular-dataset",
            name="表格资料",
            slug="tabular-data",
            data_type="tabular",
        )
        self.document_dataset = Dataset(
            id="document-dataset",
            name="文档资料",
            slug="document-data",
            data_type="document",
        )
        self.source = DataSource(
            id="source-1",
            name="资料目录",
            source_type="local_dir",
            config=prepare_source_config({"path": "."}),
        )
        self.db.add_all(
            [self.dataset, self.document_dataset, self.source]
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_plan_and_persist_type_routes(self) -> None:
        routes = [
            SourceRouteSpec(
                match={"file_type": "csv"},
                target_dataset_id=self.dataset.id,
                template_code="tabular_standard",
            ),
            SourceRouteSpec(
                match={"file_type": "pdf"},
                target_dataset_id=self.document_dataset.id,
                template_code="document_standard",
            ),
        ]
        plan = plan_source_routes(self.db, source=self.source, routes=routes)
        self.assertEqual(len(plan["routes"]), 2)
        created = create_source_routes(self.db, source=self.source, routes=routes)
        self.assertEqual(len(created), 2)
        serialized = serialize_source_route(created[0])
        self.assertEqual(serialized["template_name"], "结构化表格入库")
        self.assertEqual(serialized["compatibility_status"], "compatible")
        self.assertEqual(serialized["dataset_compatibility_status"], "compatible")

        csv_route, _ = resolve_route(
            self.db,
            source_id=self.source.id,
            file_type="csv",
            filename="orders.csv",
        )
        pdf_route, _ = resolve_route(
            self.db,
            source_id=self.source.id,
            file_type="pdf",
            filename="report.pdf",
        )
        self.assertEqual(csv_route.target_dataset_id, self.dataset.id)
        self.assertEqual(pdf_route.target_dataset_id, self.document_dataset.id)

    def test_route_plan_rejects_incompatible_file_type_and_pipeline(self) -> None:
        route = SourceRouteSpec(
            match={"file_type": "pdf"},
            target_dataset_id=self.document_dataset.id,
            template_code="tabular_standard",
        )
        with self.assertRaisesRegex(ValueError, "不能使用"):
            plan_source_routes(
                self.db,
                source=self.source,
                routes=[route],
            )

    def test_structured_route_pins_versioned_profile(self) -> None:
        profile = create_structured_profile(
            self.db,
            space_id="default",
            name="Source XML route",
            description="",
            config={
                "format": "xml",
                "record_path": "/root/record",
            },
            created_by="tester",
        )
        route = SourceRouteSpec(
            match={"file_type": "structured"},
            target_dataset_id=self.dataset.id,
            template_code="structured_standard",
            structured_profile_id=profile["id"],
            structured_profile_version=1,
        )
        created = create_source_routes(
            self.db,
            source=self.source,
            routes=[route],
        )[0]
        self.assertEqual(
            created.structured_profile_id,
            profile["id"],
        )
        self.assertEqual(created.structured_profile_version, 1)
        self.assertEqual(
            created.schema_snapshot["config"]["record_path"],
            "root/record",
        )
        serialized = serialize_source_route(created)
        self.assertEqual(
            serialized["structured_profile_id"],
            profile["id"],
        )

    def test_route_plan_rejects_missing_or_disabled_pipeline(self) -> None:
        route = SourceRouteSpec(
            match={"file_type": "csv"},
            target_dataset_id=self.dataset.id,
            template_code="missing-pipeline",
        )
        with patch(
            "app.source_routing.load_pipeline_template",
            return_value=None,
        ):
            with self.assertRaisesRegex(ValueError, "不存在"):
                plan_source_routes(
                    self.db,
                    source=self.source,
                    routes=[route],
                )
        with patch(
            "app.source_routing.load_pipeline_template",
            return_value=SimpleNamespace(
                name="Disabled pipeline",
                enabled=False,
                supported_types=["csv"],
            ),
        ):
            details = route_template_details(
                "disabled-pipeline",
                file_type="csv",
                dataset=self.dataset,
            )
        self.assertEqual(details["compatibility_status"], "disabled")
        self.assertIn("已停用", details["compatibility_message"])

    def test_local_catalog_stays_inside_allowed_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "sample.csv").write_text("id,name\n1,alpha\n", encoding="utf-8")
            (root / "other.csv").write_text("id,name\n2,beta\n", encoding="utf-8")
            self.source.config = prepare_source_config({"path": str(root)})
            self.db.commit()
            with patch("app.source_routing.MCP_ALLOWED_ROOTS", [temporary]):
                catalog = inspect_source_catalog(self.source)
                filtered = inspect_source_catalog(
                    self.source,
                    page=1,
                    page_size=1,
                    q="sample",
                    kind="file",
                )
            self.assertEqual(
                {item["name"] for item in catalog["files"]},
                {"sample.csv", "other.csv"},
            )
            self.assertEqual(filtered["total"], 1)
            self.assertEqual(filtered["files"][0]["name"], "sample.csv")
            self.assertFalse(filtered["has_more"])

    def test_route_mode_selects_dataset_per_filename(self) -> None:
        routes = [
            SourceRouteSpec(
                match={"file_type": "csv", "filename_pattern": "orders-*"},
                target_dataset_id=self.dataset.id,
                template_code="tabular_standard",
            ),
            SourceRouteSpec(
                match={"file_type": "csv", "filename_pattern": "reports-*"},
                target_dataset_id=self.document_dataset.id,
                template_code="tabular_standard",
            ),
        ]
        create_source_routes(self.db, source=self.source, routes=routes)
        job = AutoScanJob(
            id="route-job",
            name="Route job",
            source_id=self.source.id,
            dataset_id=None,
            routing_mode="routes",
            template_code="auto",
            scan_type="local",
        )
        self.db.add(job)
        self.db.commit()
        selected: list[str] = []

        def fake_ingest(_db, _job, **kwargs):
            selected.append(kwargs["dataset_id"])
            return SimpleNamespace(status="success")

        scheduler = AutoScanScheduler()
        with patch.object(scheduler, "_ingest", side_effect=fake_ingest):
            self.assertTrue(
                scheduler._ingest_file(
                    self.db,
                    job,
                    filename="orders-1.csv",
                    content=b"id,name\n1,alpha\n",
                    space_id="default",
                )
            )
            self.assertTrue(
                scheduler._ingest_file(
                    self.db,
                    job,
                    filename="reports-1.csv",
                    content=b"id,name\n2,beta\n",
                    space_id="default",
                )
            )
        self.assertEqual(selected, [self.dataset.id, self.document_dataset.id])

    def test_database_table_route_matches_table_name(self) -> None:
        routes = [
            SourceRouteSpec(
                match={"table_name": "orders"},
                target_dataset_id=self.dataset.id,
                template_code="tabular_standard",
            )
        ]
        create_source_routes(self.db, source=self.source, routes=routes)
        job = AutoScanJob(
            id="database-route-job",
            name="Database route",
            source_id=self.source.id,
            dataset_id=None,
            routing_mode="routes",
            template_code="auto",
            scan_type="database",
        )
        from app.source_routing import route_scan_file

        dataset_id, template_code = route_scan_file(
            self.db,
            job=job,
            file_type="csv",
            filename="orders.csv",
            table_name="orders",
        )
        self.assertEqual(dataset_id, self.dataset.id)
        self.assertEqual(template_code, "tabular_standard")

    def test_database_route_scan_handles_multiple_tables_independently(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source_path = Path(temporary) / "routed.db"
            connection = sqlite3.connect(source_path)
            try:
                connection.execute(
                    "CREATE TABLE customers (id INTEGER PRIMARY KEY, value TEXT)"
                )
                connection.execute(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)"
                )
                connection.execute("INSERT INTO customers VALUES (1, 'a')")
                connection.execute("INSERT INTO orders VALUES (1, 10)")
                connection.commit()
            finally:
                connection.close()
            self.source.source_type = "mysql"
            self.source.config = prepare_source_config(
                {"table_names": ["customers", "orders"]}
            )
            routes = [
                SourceRouteSpec(
                    match={"table_name": "customers"},
                    target_dataset_id=self.dataset.id,
                    template_code="tabular_standard",
                ),
                SourceRouteSpec(
                    match={"table_name": "orders"},
                    target_dataset_id=self.document_dataset.id,
                    template_code="tabular_standard",
                ),
            ]
            create_source_routes(self.db, source=self.source, routes=routes)
            job = AutoScanJob(
                id="routed-multi-db-job",
                name="Routed multi database",
                source_id=self.source.id,
                dataset_id=None,
                routing_mode="routes",
                template_code="auto",
                scan_type="database",
            )
            self.db.add(job)
            self.db.commit()
            scheduler = AutoScanScheduler()
            source_url = f"sqlite+pysqlite:///{source_path.as_posix()}"
            selected_dataset_ids: list[str] = []

            def fake_ingest(_db, _job, **kwargs):
                selected_dataset_ids.append(kwargs["dataset_id"])
                return SimpleNamespace(
                    id=f"run-{kwargs['dataset_id']}",
                    status="success",
                    error_message="",
                )

            with (
                patch("app.auto_scan.database_url", return_value=source_url),
                patch.object(scheduler, "_ingest", side_effect=fake_ingest),
            ):
                scheduler._scan_database(
                    self.db,
                    job,
                    self.source,
                    "default",
                )

            self.db.expire_all()
            self.assertEqual(
                set(job.scan_state["route_dataset_ids"]),
                {self.dataset.id, self.document_dataset.id},
            )
            self.assertEqual(
                set(selected_dataset_ids),
                {self.dataset.id, self.document_dataset.id},
            )

    def test_api_catalog_returns_safe_metadata_without_url_or_headers(self) -> None:
        source = DataSource(
            id="api-source",
            name="API source",
            source_type="api",
            config=prepare_source_config(
                {
                    "url": "https://api.example.test/data?token=secret",
                    "headers": {"Authorization": "Bearer secret"},
                    "method": "GET",
                    "pagination_type": "page",
                }
            ),
        )
        catalog = inspect_source_catalog(source)
        self.assertEqual(catalog["method"], "GET")
        self.assertTrue(catalog["configured"])
        self.assertNotIn("url", catalog)
        self.assertNotIn("headers", catalog)
        self.assertNotIn("secret", str(catalog))
