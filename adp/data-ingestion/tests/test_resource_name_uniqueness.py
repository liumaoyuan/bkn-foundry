# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import _ensure_control_resource_name_uniqueness
from app.dataset_service import merge_legacy_excel_sheet_datasets
from app.models import (
    Base,
    Dataset,
    DatasetPublication,
    DatasetTable,
    IngestionBatch,
    IngestionRun,
)
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.models import ReportGraphCollection
from app.report_graph.repository import create_graph_collection
from app.report_graph.security import Viewer


class ResourceNameUniquenessTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_graph_collection_names_are_unique_after_normalization(self) -> None:
        viewer = Viewer(subject="tester", is_admin=True)
        created = create_graph_collection(
            self.db,
            space_id="space-1",
            viewer=viewer,
            name="Fleet Graph",
        )
        self.assertEqual(
            created["name"],
            "Fleet Graph",
        )
        with self.assertRaisesRegex(ValueError, "图谱库名称已存在"):
            create_graph_collection(
                self.db,
                space_id="space-1",
                viewer=viewer,
                name="  ＦＬＥＥＴ   ｇｒａｐｈ  ",
            )
        stored = self.db.scalar(
            select(ReportGraphCollection).where(
                ReportGraphCollection.id == created["id"]
            )
        )
        self.assertEqual(stored.name_normalized, "fleet graph")

    def test_legacy_duplicate_space_names_migrate_without_blocking_startup(
        self,
    ) -> None:
        engine = create_engine("sqlite+pysqlite:///:memory:")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "CREATE TABLE data_spaces ("
                    "id VARCHAR(32) PRIMARY KEY, "
                    "name VARCHAR(120) NOT NULL, "
                    "created_at DATETIME NOT NULL)"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO data_spaces (id, name, created_at) VALUES "
                    "('space-1', 'Fleet', '2026-01-01 00:00:00'), "
                    "('space-2', ' fleet ', '2026-01-02 00:00:00')"
                )
            )

        _ensure_control_resource_name_uniqueness(engine)
        _ensure_control_resource_name_uniqueness(engine)
        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT id, name, name_normalized FROM data_spaces "
                    "ORDER BY id"
                )
            ).mappings().all()
        self.assertEqual(rows[0]["name"], "Fleet")
        self.assertEqual(rows[1]["name"], " fleet ")
        self.assertEqual(rows[0]["name_normalized"], "fleet")
        self.assertNotEqual(
            rows[0]["name_normalized"],
            rows[1]["name_normalized"],
        )
        engine.dispose()

    def test_legacy_excel_sheet_container_is_merged_into_base_dataset(self) -> None:
        parent = Dataset(
            id="excel-parent",
            name="excel_test",
            slug="excel-test",
            data_type="tabular",
            physical_table="excel_parent_records",
        )
        child = Dataset(
            id="excel-child",
            name="excel_test / 组织架构",
            slug="excel-test-org",
            data_type="tabular",
            physical_table="legacy_child_records",
            source_metadata={
                "kind": "excel_sheet",
                "base_dataset_id": parent.id,
                "base_dataset_name": parent.name,
                "sheet_name": "组织架构",
            },
        )
        table = DatasetTable(
            id="org-table",
            dataset_id=parent.id,
            display_name="组织架构",
            slug="org-structure",
            physical_table="excel_org_records",
            record_count=19,
        )
        batch = IngestionBatch(
            id="legacy-batch",
            dataset_id=child.id,
            original_name="book.xlsx",
        )
        run = IngestionRun(
            id="legacy-run",
            dataset_id=child.id,
            table_id=table.id,
            batch_id=batch.id,
            template_code="tabular_standard",
            status="success",
            original_name="book.xlsx",
            file_type="excel",
            version_number=1,
            dataset_version_number=1,
            is_current=True,
        )
        child_publication = DatasetPublication(
            dataset_id=child.id,
            status="not_published",
        )
        self.db.add_all(
            [parent, child, table, batch, run, child_publication]
        )
        self.db.commit()

        self.assertEqual(merge_legacy_excel_sheet_datasets(self.db), 1)
        self.db.expire_all()
        self.assertIsNone(self.db.get(Dataset, child.id))
        self.assertIsNone(self.db.get(DatasetPublication, child.id))
        self.assertEqual(self.db.get(IngestionRun, run.id).dataset_id, parent.id)
        self.assertEqual(self.db.get(IngestionBatch, batch.id).dataset_id, parent.id)
        refreshed = self.db.get(Dataset, parent.id)
        self.assertEqual(refreshed.record_count, 19)
        self.assertEqual(refreshed.current_version_number, 1)
        self.assertEqual(
            (refreshed.source_metadata or {}).get("dataset_role"),
            "container",
        )


if __name__ == "__main__":
    unittest.main()
