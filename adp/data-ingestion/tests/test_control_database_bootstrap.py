# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import create_engine, func, inspect, select, text
from sqlalchemy.exc import IntegrityError

from app.control_database_bootstrap import (
    ControlDatabaseAlreadyInitialized,
    initialize_user_control_database,
    test_control_database,
)
from app.database import (
    SessionLocal,
    _ensure_agent_approval_columns,
    _ensure_dataset_storage_columns,
    _ensure_report_graph_columns,
    configure_control_database,
    control_database_status,
    control_database_url,
    create_control_schema,
    create_space_schema,
    _engine_options,
    init_database,
    list_data_spaces,
    reset_control_database,
)
from app.config import internal_control_database_url
from app.models import (
    Base,
    CONTROL_TABLE_NAMES,
    DataSource,
    DataSpace,
    Dataset,
    PipelineTemplate,
    SPACE_TABLE_NAMES,
    SPACE_TABLES,
)
from app.report_graph.models import REPORT_GRAPH_TABLE_NAMES


class ControlDatabaseBootstrapTest(unittest.TestCase):
    def test_internal_control_database_url_uses_encoded_mariadb_credentials(
        self,
    ) -> None:
        with patch.dict(
            os.environ,
            {
                "DATA_INGESTION_INTERNAL_CONTROL_DATABASE": "true",
                "MARIADB_HOST": "mariadb",
                "MARIADB_PORT": "3306",
                "MARIADB_USER": "jiuge-bkn",
                "MARIADB_PASSWORD": "p@ss:/word",
                "DATA_INGESTION_CONTROL_DATABASE_NAME": "adp",
            },
            clear=False,
        ):
            self.assertEqual(
                internal_control_database_url(),
                "mysql+pymysql://jiuge-bkn:p%40ss%3A%2Fword@mariadb:3306/"
                "adp?charset=utf8mb4",
            )

    def test_mysql_pool_capacity_handles_long_agent_turns(self) -> None:
        options = _engine_options("mysql+pymysql://user:secret@db/example")

        self.assertEqual(options["pool_size"], 8)
        self.assertEqual(options["max_overflow"], 8)
        self.assertEqual(options["pool_timeout"], 30)
        self.assertEqual(options["pool_recycle"], 1800)
        self.assertTrue(options["pool_use_lifo"])

    def test_mariadb_approval_encryption_column_migration_is_valid(self) -> None:
        statements: list[str] = []

        class Inspector:
            def get_table_names(self):
                return ["agent_approvals"]

            def get_columns(self, _table_name):
                return [{"name": "id"}]

        class Connection:
            def execute(self, statement):
                statements.append(str(statement))

        class Transaction:
            def __enter__(self):
                return Connection()

            def __exit__(self, *_args):
                return False

        class Engine:
            class dialect:
                name = "mysql"

            def begin(self):
                return Transaction()

        with patch("app.database.inspect", return_value=Inspector()):
            _ensure_agent_approval_columns(Engine())

        self.assertEqual(len(statements), 3)
        self.assertIn("ADD COLUMN arguments_encrypted LONGTEXT NULL", statements[0])
        self.assertIn("SET arguments_encrypted = ''", statements[1])
        self.assertIn(
            "MODIFY COLUMN arguments_encrypted LONGTEXT NOT NULL", statements[2]
        )
        self.assertFalse(any("TEXT NOT NULL DEFAULT" in item for item in statements))

    def test_legacy_dataset_names_are_backfilled_and_made_unique(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            engine = create_engine(
                f"sqlite+pysqlite:///{(Path(temporary) / 'legacy.db').as_posix()}"
            )
            try:
                with engine.begin() as connection:
                    connection.execute(
                        text(
                            "CREATE TABLE datasets ("
                            "id VARCHAR(32) PRIMARY KEY, "
                            "name VARCHAR(120) NOT NULL, "
                            "slug VARCHAR(120) NOT NULL UNIQUE, "
                            "description TEXT NOT NULL DEFAULT '', "
                            "data_type VARCHAR(32) NOT NULL DEFAULT 'mixed', "
                            "target_table VARCHAR(120) NOT NULL DEFAULT '', "
                            "record_count INTEGER NOT NULL DEFAULT 0, "
                            "created_at DATETIME NOT NULL)"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO datasets "
                            "(id, name, slug, created_at) VALUES "
                            "('legacy-1', 'Navy', 'legacy-navy-1', CURRENT_TIMESTAMP),"
                            "('legacy-2', ' navy ', 'legacy-navy-2', CURRENT_TIMESTAMP)"
                        )
                    )

                _ensure_dataset_storage_columns(engine)

                columns = {
                    item["name"]
                    for item in inspect(engine).get_columns("datasets")
                }
                self.assertIn("name_normalized", columns)
                indexes = {
                    item["name"]
                    for item in inspect(engine).get_indexes("datasets")
                }
                unique_constraints = {
                    item["name"]
                    for item in inspect(engine).get_unique_constraints("datasets")
                }
                self.assertTrue(
                    "ux_datasets_name_normalized" in indexes
                    or "ux_datasets_name_normalized" in unique_constraints
                )
                with engine.begin() as connection:
                    normalized_values = connection.execute(
                        text(
                            "SELECT name_normalized FROM datasets "
                            "ORDER BY id"
                        )
                    ).scalars().all()
                    self.assertEqual(len(normalized_values), 2)
                    self.assertEqual(len(set(normalized_values)), 2)
                    connection.execute(
                        text(
                            "INSERT INTO datasets "
                            "(id, name, slug, data_type, name_normalized, "
                            "created_at) VALUES "
                            "('legacy-3', 'NAVY', 'legacy-navy-3', 'tabular', "
                            "'navy', CURRENT_TIMESTAMP)"
                        )
                    )
                self.fail("normalized duplicate insert should be rejected")
            except IntegrityError:
                pass
            finally:
                engine.dispose()

    def setUp(self) -> None:
        original = control_database_status()
        self.original_url = control_database_url()
        self.original_source = original.source
        reset_control_database()

    def tearDown(self) -> None:
        reset_control_database()
        if self.original_url:
            configure_control_database(
                self.original_url,
                source=self.original_source,
            )
            init_database()

    def test_sqlite_probe_reports_database_state(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "control.db"
            database_url = f"sqlite+pysqlite:///{database_path.as_posix()}"

            result = test_control_database(database_url)

            self.assertTrue(result["connected"])
            self.assertFalse(result["database_exists"])
            self.assertEqual(result["database_name"], database_path.as_posix())

    def test_control_and_data_space_schemas_are_separated(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            control_engine = create_engine(
                f"sqlite+pysqlite:///{(root / 'control.db').as_posix()}"
            )
            space_engine = create_engine(
                f"sqlite+pysqlite:///{(root / 'space.db').as_posix()}"
            )
            try:
                create_control_schema(control_engine)
                create_space_schema(space_engine)

                control_tables = set(inspect(control_engine).get_table_names())
                space_tables = set(inspect(space_engine).get_table_names())

                self.assertEqual(control_tables, set(CONTROL_TABLE_NAMES))
                self.assertEqual(space_tables, {table.name for table in SPACE_TABLES})
                self.assertFalse(control_tables & space_tables)
                self.assertIn("data_spaces", control_tables)
                self.assertIn("pipeline_templates", control_tables)
                self.assertIn("instance_mounts", control_tables)
                self.assertIn("instance_mount_sources", control_tables)
                self.assertIn("datasets", space_tables)
                self.assertNotIn("pipeline_templates", space_tables)
                self.assertNotIn("data_spaces", space_tables)
                self.assertNotIn("instance_mounts", space_tables)
                self.assertNotIn("instance_mount_sources", space_tables)
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES)
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES.issubset(space_tables))
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES.isdisjoint(control_tables))
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES.issubset(SPACE_TABLE_NAMES))
                self.assertTrue(
                    REPORT_GRAPH_TABLE_NAMES.isdisjoint(CONTROL_TABLE_NAMES)
                )
            finally:
                control_engine.dispose()
                space_engine.dispose()

    def test_existing_space_upgrade_creates_report_graph_tables(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            space_engine = create_engine(
                f"sqlite+pysqlite:///{(Path(temporary) / 'space.db').as_posix()}"
            )
            try:
                Base.metadata.tables["datasets"].create(space_engine)
                self.assertFalse(
                    REPORT_GRAPH_TABLE_NAMES
                    & set(inspect(space_engine).get_table_names())
                )

                create_space_schema(space_engine)

                upgraded_tables = set(inspect(space_engine).get_table_names())
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES.issubset(upgraded_tables))
                self.assertIn("datasets", upgraded_tables)
            finally:
                space_engine.dispose()

    def test_fresh_formal_initialization_creates_all_report_graph_tables(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database_path = root / "control.db"
            config_path = root / "control-database.json"
            database_url = (
                f"sqlite+pysqlite:///{database_path.as_posix()}?check_same_thread=false"
            )
            with patch(
                "app.database.CONTROL_DATABASE_CONFIG_PATH",
                config_path,
            ):
                initialize_user_control_database(
                    database_url,
                    create_database=True,
                )
            verification_engine = create_engine(database_url)
            try:
                initialized_tables = set(inspect(verification_engine).get_table_names())
                self.assertTrue(REPORT_GRAPH_TABLE_NAMES.issubset(initialized_tables))
                self.assertTrue(set(CONTROL_TABLE_NAMES).issubset(initialized_tables))
            finally:
                verification_engine.dispose()
                reset_control_database()

    def test_existing_report_rows_are_assigned_to_default_graph_collection(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            engine = create_engine(
                f"sqlite+pysqlite:///{(Path(temporary) / 'space.db').as_posix()}"
            )
            try:
                Base.metadata.tables["report_graph_collection"].create(engine)
                with engine.begin() as connection:
                    connection.execute(
                        text(
                            "CREATE TABLE report_graph_report "
                            "(id VARCHAR(32) PRIMARY KEY, space_id VARCHAR(64) NOT NULL)"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO report_graph_report (id, space_id) "
                            "VALUES ('report-1', 'space-1')"
                        )
                    )

                _ensure_report_graph_columns(engine)

                columns = {
                    item["name"]
                    for item in inspect(engine).get_columns("report_graph_report")
                }
                self.assertIn("graph_id", columns)
                with engine.connect() as connection:
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT graph_id FROM report_graph_report "
                                "WHERE id = 'report-1'"
                            )
                        ).scalar_one(),
                        "default",
                    )
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT name, is_default "
                                "FROM report_graph_collection "
                                "WHERE space_id = 'space-1'"
                            )
                        ).one(),
                        ("默认图谱", 1),
                    )
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT current_version_number "
                                "FROM report_graph_collection "
                                "WHERE space_id = 'space-1'"
                            )
                        ).scalar_one(),
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT COUNT(*) "
                                "FROM report_graph_collection_version "
                                "WHERE space_id = 'space-1'"
                            )
                        ).scalar_one(),
                        0,
                    )
            finally:
                engine.dispose()

    def test_report_graph_collection_migration_drops_creation_version(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            engine = create_engine(
                f"sqlite+pysqlite:///{(Path(temporary) / 'space.db').as_posix()}"
            )
            try:
                Base.metadata.tables["report_graph_collection"].create(engine)
                Base.metadata.tables["report_graph_collection_version"].create(
                    engine
                )
                with engine.begin() as connection:
                    connection.execute(
                        text(
                            "INSERT INTO report_graph_collection "
                            "(id, space_id, name, name_normalized, description, "
                            "status, lifecycle_status, current_version_number, "
                            "is_default, created_by, deleted_by, delete_reason, "
                            "created_at, updated_at) "
                            "VALUES ('legacy-graph', 'space-1', '旧图谱', '旧图谱', '', "
                            "'active', 'active', 2, FALSE, 'tester', '', '', "
                            "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO report_graph_collection "
                            "(id, space_id, name, name_normalized, description, "
                            "status, lifecycle_status, current_version_number, "
                            "is_default, created_by, deleted_by, delete_reason, "
                            "created_at, updated_at) "
                            "VALUES ('empty-graph', 'space-1', '空图谱', '空图谱', '', "
                            "'active', 'active', 1, FALSE, 'tester', '', '', "
                            "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO report_graph_collection_version "
                            "(id, space_id, graph_id, version_number, operation_type, "
                            "lifecycle_status, reason, actor, snapshot_json, created_at) "
                            "VALUES "
                            "('version-create', 'space-1', 'legacy-graph', 1, "
                            "'create_collection', 'active', '', 'tester', '{}', "
                            "CURRENT_TIMESTAMP), "
                            "('version-ingest', 'space-1', 'legacy-graph', 2, "
                            "'ingest_report', 'active', '入库报文', 'tester', '{}', "
                            "CURRENT_TIMESTAMP)"
                        )
                    )
                    connection.execute(
                        text(
                            "INSERT INTO report_graph_collection_version "
                            "(id, space_id, graph_id, version_number, operation_type, "
                            "lifecycle_status, reason, actor, snapshot_json, created_at) "
                            "VALUES ('version-empty', 'space-1', 'empty-graph', 1, "
                            "'create_collection', 'active', '', 'tester', '{}', "
                            "CURRENT_TIMESTAMP)"
                        )
                    )

                _ensure_report_graph_columns(engine)

                with engine.connect() as connection:
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT current_version_number "
                                "FROM report_graph_collection "
                                "WHERE id = 'legacy-graph'"
                            )
                        ).scalar_one(),
                        1,
                    )
                    rows = connection.execute(
                        text(
                            "SELECT version_number, operation_type "
                            "FROM report_graph_collection_version "
                            "WHERE graph_id = 'legacy-graph'"
                        )
                    ).all()
                    self.assertEqual(rows, [(1, "ingest_report")])
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT current_version_number "
                                "FROM report_graph_collection "
                                "WHERE id = 'empty-graph'"
                            )
                        ).scalar_one(),
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            text(
                                "SELECT COUNT(*) "
                                "FROM report_graph_collection_version "
                                "WHERE graph_id = 'empty-graph'"
                            )
                        ).scalar_one(),
                        0,
                    )
            finally:
                engine.dispose()

    def test_user_initialization_creates_schema_and_encrypted_config(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database_path = root / "control.db"
            config_path = root / "control-database.json"
            database_url = (
                f"sqlite+pysqlite:///{database_path.as_posix()}?check_same_thread=false"
            )

            with patch(
                "app.database.CONTROL_DATABASE_CONFIG_PATH",
                config_path,
            ):
                initialize_user_control_database(
                    database_url,
                    create_database=True,
                )

            status = control_database_status()
            self.assertTrue(status.initialized)
            self.assertEqual(status.source, "user")
            self.assertTrue(database_path.is_file())
            self.assertGreaterEqual(len(list_data_spaces()), 1)
            db = SessionLocal()
            try:
                self.assertEqual(
                    db.scalar(select(func.count(Dataset.id))) or 0,
                    0,
                )
                self.assertEqual(
                    db.scalar(select(func.count(DataSource.id))) or 0,
                    0,
                )
                self.assertEqual(
                    db.scalar(select(func.count(PipelineTemplate.id))) or 0,
                    6,
                )
            finally:
                db.close()

            raw_config = config_path.read_text(encoding="utf-8")
            payload = json.loads(raw_config)
            self.assertNotIn(database_url, raw_config)
            self.assertIn("database_url_encrypted", payload)
            self.assertEqual(payload["version"], 1)
            reset_control_database()

    def test_initialized_control_database_cannot_be_changed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first_path = root / "first.db"
            second_path = root / "second.db"
            config_path = root / "control-database.json"
            first_url = f"sqlite+pysqlite:///{first_path.as_posix()}"
            second_url = f"sqlite+pysqlite:///{second_path.as_posix()}"

            with patch(
                "app.database.CONTROL_DATABASE_CONFIG_PATH",
                config_path,
            ):
                initialize_user_control_database(first_url)
                with self.assertRaises(ControlDatabaseAlreadyInitialized):
                    initialize_user_control_database(second_url)

            self.assertEqual(control_database_url(), first_url)
            self.assertTrue(first_path.is_file())
            self.assertFalse(second_path.is_file())
            self.assertEqual(control_database_status().source, "user")
            reset_control_database()

    def test_production_does_not_auto_create_a_control_space(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "control.db"
            database_url = f"sqlite+pysqlite:///{database_path.as_posix()}"
            configure_control_database(database_url, source="test")
            init_database()
            db = SessionLocal()
            try:
                db.query(DataSpace).delete(synchronize_session=False)
                db.commit()
            finally:
                db.close()
            with patch("app.database.APP_ENV", "production"):
                init_database()
            self.assertEqual(list_data_spaces(), [])
            reset_control_database()


if __name__ == "__main__":
    unittest.main()
