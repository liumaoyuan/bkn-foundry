# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.agent_batch_service import create_batch_plan, load_batch_plan
from app.models import (
    AgentMessage,
    AgentSession,
    Base,
    BulkBatchItem,
    Dataset,
)
from app.schemas import AgentBatchPlanCreate, BatchGroupSpec
from app.seed import seed_database
from app.structured_profile_service import create_structured_profile


class AgentStructuredPlanTest(unittest.TestCase):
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
        seed_database(self.db, include_examples=False)
        self.session = AgentSession(owner_id="alice", title="structured")
        self.dataset = Dataset(
            id="dataset-structured-agent",
            name="结构化数据",
            slug="structured-agent",
            data_type="tabular",
        )
        self.db.add_all([self.session, self.dataset])
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_agent_auto_selects_structured_pipeline_and_pins_profile(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            xml_path = root / "records.xml"
            xml_path.write_text(
                "<root>"
                + "".join(
                    f"<record><id>{index}</id></record>"
                    for index in range(1, 4)
                )
                + "</root>",
                encoding="utf-8",
            )
            csv_path = root / "records.csv"
            csv_path.write_text("id,name\n1,alpha\n", encoding="utf-8")
            attachments = [
                {
                    "id": "xml-attachment",
                    "filename": xml_path.name,
                    "file_path": str(xml_path),
                    "file_type": "structured",
                    "sha256": "xml-sha",
                },
                {
                    "id": "csv-attachment",
                    "filename": csv_path.name,
                    "file_path": str(csv_path),
                    "file_type": "csv",
                    "sha256": "csv-sha",
                },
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
            profile = create_structured_profile(
                self.db,
                space_id="default",
                name="Agent XML profile",
                description="",
                config={
                    "format": "xml",
                    "record_path": "/root/record",
                },
                created_by="alice",
            )
            self.db.commit()
            payload = AgentBatchPlanCreate(
                data_space_id="default",
                attachment_ids=[
                    "xml-attachment",
                    "csv-attachment",
                ],
                groups=[
                    BatchGroupSpec(
                        data_type_group="tabular_group",
                        template_code="auto",
                        attachment_ids=["xml-attachment"],
                        target_dataset_id=self.dataset.id,
                        dataset_action="use_existing",
                        structured_profile_id=profile["id"],
                        structured_profile_version=1,
                    ),
                    BatchGroupSpec(
                        data_type_group="tabular_group",
                        template_code="auto",
                        attachment_ids=["csv-attachment"],
                        target_dataset_id=self.dataset.id,
                        dataset_action="use_existing",
                    ),
                ],
            )
            with patch(
                "app.agent_batch_service.load_pipeline_template",
                return_value=SimpleNamespace(supported_types=["structured"]),
            ):
                plan = create_batch_plan(
                    self.db,
                    session=self.session,
                    space_id="default",
                    payload=payload,
                )
            loaded = load_batch_plan(self.db, plan.id)
            structured_group = next(
                group
                for group in loaded.groups
                if "xml-attachment" in group.attachment_ids
            )
            self.assertEqual(
                structured_group.template_code,
                "structured_standard",
            )
            self.assertEqual(
                structured_group.table_intent["structured_profile"][
                    "profile_id"
                ],
                profile["id"],
            )
            structured_item = next(
                item
                for item in loaded.items
                if item.attachment_id == "xml-attachment"
            )
            bulk_item = self.db.scalar(
                select(BulkBatchItem).where(
                    BulkBatchItem.id == structured_item.bulk_item_id
                )
            )
            self.assertIsNotNone(bulk_item)
            self.assertEqual(
                bulk_item.structured_profile_id,
                profile["id"],
            )
            self.assertEqual(bulk_item.structured_profile_version, 1)
            self.assertIn(
                "id",
                {
                    field["name"]
                    for field in bulk_item.schema_snapshot["field_schema"]
                },
            )


if __name__ == "__main__":
    unittest.main()

