# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt.

from __future__ import annotations

import os
import unittest
from pathlib import Path
from uuid import uuid4

from sqlalchemy import create_engine, delete, make_url, text
from sqlalchemy.dialects.mysql import dialect as mysql_dialect
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateTable

from app.agent_batch_service import (
    load_batch_plan,
    recover_interrupted_batch_plans,
)
from app.dataset_naming import normalize_dataset_name
from app.dataset_service import create_dataset_record
from app.models import (
    AgentBatchGroup,
    AgentBatchItem,
    AgentBatchPlan,
    AgentSession,
    Base,
    Dataset,
)
from app.record_storage import drop_dedicated_table


MARIADB_TEST_URL = os.environ.get("DATA_INGESTION_MARIADB_TEST_URL", "")


class MariaDbMigrationContractTest(unittest.TestCase):
    def test_migration_adds_normalized_name_unique_index(self) -> None:
        migration = (
            Path(__file__).resolve().parents[1]
            / "migrations"
            / "mariadb"
            / "20261206_dataset_name_uniqueness.sql"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "ADD COLUMN IF NOT EXISTS name_normalized VARCHAR(160) NULL",
            migration,
        )
        self.assertIn(
            "CREATE UNIQUE INDEX IF NOT EXISTS ux_datasets_name_normalized",
            migration,
        )
        self.assertIn("ON datasets (name_normalized)", migration)

    def test_dataset_model_compiles_to_a_mariadb_unique_key(self) -> None:
        ddl = str(
            CreateTable(Dataset.__table__).compile(
                dialect=mysql_dialect(),
            )
        )
        self.assertIn("UNIQUE (name_normalized)", ddl)


@unittest.skipUnless(
    MARIADB_TEST_URL,
    "set DATA_INGESTION_MARIADB_TEST_URL to run target MariaDB regressions",
)
class MariaDbAgentRegressionTest(unittest.TestCase):
    """Target-database checks; never runs without an explicit test URL."""

    @classmethod
    def setUpClass(cls) -> None:
        database_name = make_url(MARIADB_TEST_URL).database or ""
        if "test" not in database_name.casefold():
            raise unittest.SkipTest(
                "target test URL database name must contain 'test'"
            )
        cls.engine = create_engine(MARIADB_TEST_URL, pool_pre_ping=True)
        Base.metadata.create_all(cls.engine)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.engine.dispose()

    def test_normalized_name_unique_constraint_and_restart_summary(self) -> None:
        suffix = uuid4().hex[:10]
        dataset_name = f"Agent Mariadb {suffix}"
        db = Session(self.engine)
        dataset: Dataset | None = None
        session: AgentSession | None = None
        plan: AgentBatchPlan | None = None
        try:
            dataset = create_dataset_record(
                db,
                name=dataset_name,
                data_type="tabular",
            )
            with self.assertRaisesRegex(ValueError, "规范化名称"):
                create_dataset_record(
                    db,
                    name=f"  {dataset_name.upper()}  ",
                    data_type="tabular",
                )

            session = AgentSession(
                owner_id="mariadb-regression",
                title=f"Batch {suffix}",
            )
            db.add(session)
            db.flush()
            plan = AgentBatchPlan(
                session_id=session.id,
                data_space_id="default",
                status="running",
                created_by="mariadb-regression",
                summary={"failed": 0, "running": 1},
            )
            db.add(plan)
            db.flush()
            group = AgentBatchGroup(
                plan_id=plan.id,
                data_type_group="tabular_group",
                file_types=["csv"],
                attachment_ids=[f"attachment-{suffix}"],
                template_code="tabular_standard",
                target_dataset_id=dataset.id,
                target_dataset_name=dataset.name,
            )
            db.add(group)
            db.flush()
            item = AgentBatchItem(
                plan_id=plan.id,
                group_id=group.id,
                attachment_id=f"attachment-{suffix}",
                file_path=f"/tmp/{suffix}.csv",
                filename=f"{suffix}.csv",
                file_type="csv",
                template_code="tabular_standard",
                target_dataset_id=dataset.id,
                target_dataset_name=dataset.name,
                status="running",
            )
            db.add(item)
            db.commit()

            self.assertEqual(recover_interrupted_batch_plans(db), 1)
            recovered = load_batch_plan(db, plan.id)
            self.assertEqual(recovered.status, "failed")
            self.assertEqual(recovered.summary["failed"], 1)
            self.assertEqual(recovered.summary["running"], 0)
            self.assertEqual(db.get(AgentBatchItem, item.id).status, "failed")

            normalized = normalize_dataset_name(dataset_name)
            with self.assertRaises(IntegrityError):
                db.execute(
                    text(
                        "INSERT INTO datasets "
                        "(id, name, name_normalized, slug, description, "
                        "data_type, target_table, storage_mode, upsert_keys, "
                        "physical_table, partition_mode, record_count, "
                        "created_at) VALUES "
                        "(:id, :name, :normalized, :slug, '', 'tabular', "
                        "'dup', 'dedicated', '[]', '', '', 0, CURRENT_TIMESTAMP)"
                    ),
                    {
                        "id": uuid4().hex,
                        "name": dataset_name,
                        "normalized": normalized,
                        "slug": f"duplicate-{suffix}",
                    },
                )
            db.rollback()
        finally:
            dataset_id = dataset.id if dataset is not None else ""
            dataset_table = (
                dataset.physical_table if dataset is not None else ""
            )
            session_id = session.id if session is not None else ""
            plan_id = plan.id if plan is not None else ""
            db.close()
            cleanup = Session(self.engine)
            try:
                if plan_id:
                    cleanup.execute(
                        delete(AgentBatchItem).where(
                            AgentBatchItem.plan_id == plan_id
                        )
                    )
                    cleanup.execute(
                        delete(AgentBatchGroup).where(
                            AgentBatchGroup.plan_id == plan_id
                        )
                    )
                    cleanup.execute(
                        delete(AgentBatchPlan).where(
                            AgentBatchPlan.id == plan_id
                        )
                    )
                if session_id:
                    cleanup.execute(
                        delete(AgentSession).where(
                            AgentSession.id == session_id
                        )
                    )
                if dataset_id:
                    cleanup.execute(
                        delete(Dataset).where(Dataset.id == dataset_id)
                    )
                cleanup.commit()
                if dataset_table:
                    drop_dedicated_table(
                        self.engine,
                        dataset_table,
                    )
            finally:
                cleanup.close()


if __name__ == "__main__":
    unittest.main()
