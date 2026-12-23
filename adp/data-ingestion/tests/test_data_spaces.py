# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import time
import unittest
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest import mock
from uuid import uuid4

from fastapi import HTTPException, Request
from sqlalchemy import inspect

import app.database as database_module
from app.database import (
    SessionLocal,
    control_database_url,
    get_db,
    init_database,
    invalidate_space_cache,
    initialize_space_database,
    session_for_space,
    validate_database_url,
)
from app.models import DataSpace, Dataset
from app.schemas import DataSpaceConnectionTest, DataSpaceCreate
from app.space_api import (
    create_data_space,
    delete_data_space,
    set_default_data_space,
    test_data_space as run_test_data_space,
    test_data_space_connection as run_test_data_space_connection,
)


class DataSpaceRoutingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_space_routes_data_to_an_independent_database(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "space.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"海洋数据 {suffix}",
                    slug=f"marine-{suffix}",
                    database_url=f"sqlite+pysqlite:///{database_path.as_posix()}",
                )
            )
            target = session_for_space(space.slug)
            dataset = Dataset(
                name=f"Space dataset {suffix}",
                slug=f"space-dataset-{suffix}",
                description="Independent database routing test",
                data_type="tabular",
                target_table="space_dataset",
            )
            try:
                target.add(dataset)
                target.commit()
                target.refresh(dataset)
                target_tables = set(inspect(target.get_bind()).get_table_names())
                self.assertNotIn("pipeline_templates", target_tables)
                self.assertNotIn("instance_mounts", target_tables)
                self.assertNotIn("instance_mount_sources", target_tables)

                control = SessionLocal()
                try:
                    self.assertIsNone(control.get(Dataset, dataset.id))
                    control_tables = set(inspect(control.get_bind()).get_table_names())
                    self.assertIn("pipeline_templates", control_tables)
                    self.assertIn("instance_mounts", control_tables)
                    self.assertIn("instance_mount_sources", control_tables)
                finally:
                    control.close()

                request = Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "path": "/api/datasets",
                        "headers": [
                            (
                                b"x-data-ingestion-space",
                                space.slug.encode("ascii"),
                            )
                        ],
                        "query_string": b"",
                        "scheme": "http",
                        "server": ("testserver", 80),
                        "client": ("testclient", 50000),
                    }
                )
                dependency = get_db(request)
                routed = next(dependency)
                try:
                    self.assertIsNotNone(routed.get(Dataset, dataset.id))
                    self.assertEqual(request.state.data_space_id, space.id)
                finally:
                    dependency.close()
            finally:
                target.close()
                configured_engine = initialize_space_database(space)
                configured_engine.dispose()
                invalidate_space_cache(space.id)
                control = SessionLocal()
                try:
                    stored = control.get(DataSpace, space.id)
                    if stored is not None:
                        control.delete(stored)
                        control.commit()
                finally:
                    control.close()

    def test_request_without_selected_space_is_rejected(self) -> None:
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "path": "/api/datasets",
                "headers": [],
                "query_string": b"",
                "scheme": "http",
                "server": ("testserver", 80),
                "client": ("testclient", 50000),
            }
        )
        with self.assertRaises(HTTPException) as caught:
            next(get_db(request))
        self.assertEqual(caught.exception.status_code, 400)
        self.assertEqual(caught.exception.detail, "请选择数据空间")

    def test_successful_reconnect_clears_previous_error_status(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "recover.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"恢复数据空间 {suffix}",
                    slug=f"recover-{suffix}",
                    database_url=f"sqlite+pysqlite:///{database_path.as_posix()}",
                )
            )
            first = session_for_space(space.slug)
            first.close()
            control = SessionLocal()
            try:
                stored = control.get(DataSpace, space.id)
                self.assertIsNotNone(stored)
                stored.status = "error"
                stored.last_error = "operational error"
                control.commit()
            finally:
                control.close()

            recovered = session_for_space(space.slug)
            recovered.close()

            control = SessionLocal()
            try:
                stored = control.get(DataSpace, space.id)
                self.assertIsNotNone(stored)
                self.assertEqual(stored.status, "ready")
                self.assertEqual(stored.last_error, "")
            finally:
                control.close()
                configured_engine = initialize_space_database(space)
                configured_engine.dispose()
                invalidate_space_cache(space.id)
                control = SessionLocal()
                try:
                    stored = control.get(DataSpace, space.id)
                    if stored is not None:
                        control.delete(stored)
                        control.commit()
                finally:
                    control.close()

    def test_reconnect_warms_session_cache_for_immediate_reads(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "warm-reconnect.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"热连接恢复 {suffix}",
                    slug=f"warm-reconnect-{suffix}",
                    database_url=(
                        f"sqlite+pysqlite:///{database_path.as_posix()}"
                    ),
                )
            )
            try:
                invalidate_space_cache(space.id)
                with mock.patch(
                    "app.space_api.initialize_space_database",
                    wraps=database_module.initialize_space_database,
                ) as initialize:
                    result = run_test_data_space(space.id)
                    self.assertTrue(result["connected"])
                    session = session_for_space(space.slug)
                    session.close()
                self.assertEqual(initialize.call_count, 1)
            finally:
                delete_data_space(space.id)

    def test_concurrent_recovery_initializes_space_only_once(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "concurrent-reconnect.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"并发连接恢复 {suffix}",
                    slug=f"concurrent-reconnect-{suffix}",
                    database_url=(
                        f"sqlite+pysqlite:///{database_path.as_posix()}"
                    ),
                )
            )
            original_initialize = database_module.initialize_space_database

            def delayed_initialize(target_space):
                time.sleep(0.05)
                return original_initialize(target_space)

            try:
                invalidate_space_cache(space.id)
                with mock.patch(
                    "app.database.initialize_space_database",
                    side_effect=delayed_initialize,
                ) as initialize:
                    with ThreadPoolExecutor(max_workers=4) as executor:
                        sessions = list(
                            executor.map(
                                lambda _index: session_for_space(space.slug),
                                range(4),
                            )
                        )
                    for session in sessions:
                        session.close()
                self.assertEqual(initialize.call_count, 1)
            finally:
                delete_data_space(space.id)

    def test_runtime_connection_failure_marks_space_error(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "runtime-error.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"运行时断开 {suffix}",
                    slug=f"runtime-error-{suffix}",
                    database_url=(
                        f"sqlite+pysqlite:///{database_path.as_posix()}"
                    ),
                )
            )
            try:
                invalidate_space_cache(space.id)
                with mock.patch(
                    "app.database.initialize_space_database",
                    side_effect=RuntimeError("database unavailable"),
                ):
                    with self.assertRaises(RuntimeError):
                        session_for_space(space.slug)
                control = SessionLocal()
                try:
                    stored = control.get(DataSpace, space.id)
                    self.assertIsNotNone(stored)
                    self.assertEqual(stored.status, "error")
                    self.assertTrue(stored.last_error)
                finally:
                    control.close()
            finally:
                delete_data_space(space.id)

    def test_accepts_mysql_and_mariadb_external_urls(self) -> None:
        for database_url in (
            "mysql+pymysql://user:password@mysql.example.com:3306/data_space",
            "mariadb+pymysql://user:password@mariadb.example.com:3306/data_space",
            "postgresql+psycopg://user:password@postgres.example.com:5432/data_space",
        ):
            with self.subTest(database_url=database_url):
                self.assertEqual(validate_database_url(database_url), database_url)

    def test_user_can_select_the_default_data_space(self) -> None:
        suffix = uuid4().hex[:8]
        control = SessionLocal()
        first = DataSpace(
            id=f"first-{suffix}",
            name=f"第一空间 {suffix}",
            slug=f"first-{suffix}",
            database_url_encrypted="unused",
            database_label="mysql://first/db",
            is_default=True,
            status="ready",
        )
        second = DataSpace(
            id=f"second-{suffix}",
            name=f"第二空间 {suffix}",
            slug=f"second-{suffix}",
            database_url_encrypted="unused",
            database_label="mysql://second/db",
            is_default=False,
            status="ready",
        )
        control.add_all([first, second])
        control.commit()
        try:
            selected = set_default_data_space(second.id)
            self.assertTrue(selected.is_default)
            control.expire_all()
            self.assertFalse(control.get(DataSpace, first.id).is_default)
            self.assertTrue(control.get(DataSpace, second.id).is_default)
            self.assertEqual(
                sum(
                    1
                    for item in control.query(DataSpace)
                    .filter(DataSpace.id.in_([first.id, second.id]))
                    .all()
                    if item.is_default
                ),
                1,
            )
        finally:
            control.query(DataSpace).filter(
                DataSpace.id.in_([first.id, second.id])
            ).delete(synchronize_session=False)
            control.commit()
            control.close()

    def test_control_database_cannot_be_registered_as_a_data_space(self) -> None:
        with self.assertRaises(HTTPException) as caught:
            create_data_space(
                DataSpaceCreate(
                    name="不允许的控制库空间",
                    slug=f"control-{uuid4().hex[:8]}",
                    database_url=control_database_url(),
                )
            )
        self.assertEqual(caught.exception.status_code, 409)
        self.assertIn("控制库", caught.exception.detail)

    def test_connection_preflight_checks_schema_without_registering_space(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "preflight.db"
            database_url = f"sqlite+pysqlite:///{database_path.as_posix()}"
            result = run_test_data_space_connection(
                DataSpaceConnectionTest(database_url=database_url)
            )
            self.assertTrue(result["connected"])
            self.assertTrue(result["schema_initialized"])

            control = SessionLocal()
            try:
                self.assertIsNone(
                    control.query(DataSpace)
                    .filter(DataSpace.database_label == result["database_label"])
                    .one_or_none()
                )
            finally:
                control.close()

            with closing(sqlite3.connect(database_path)) as connection:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    )
                }
            self.assertIn("datasets", tables)

    def test_failed_schema_initialization_does_not_leave_an_empty_space(self) -> None:
        suffix = uuid4().hex[:8]
        slug = f"failed-{suffix}"
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "failed.db"
            with mock.patch(
                "app.space_api.initialize_space_database",
                side_effect=RuntimeError("CREATE command denied"),
            ):
                with self.assertRaises(HTTPException) as caught:
                    create_data_space(
                        DataSpaceCreate(
                            name=f"失败空间 {suffix}",
                            slug=slug,
                            database_url=(
                                f"sqlite+pysqlite:///{database_path.as_posix()}"
                            ),
                        )
                    )
            self.assertEqual(caught.exception.status_code, 409)
            self.assertIn("权限", caught.exception.detail)
            control = SessionLocal()
            try:
                self.assertIsNone(
                    control.query(DataSpace)
                    .filter(DataSpace.slug == slug)
                    .one_or_none()
                )
            finally:
                control.close()

    def test_connection_failure_is_not_reported_as_ddl_permission_error(self) -> None:
        database_url = "mysql+pymysql://wrong:password@127.0.0.1:3306/missing_db"
        with mock.patch(
            "app.space_api.connect_space_database",
            side_effect=RuntimeError("Access denied for user"),
        ):
            with self.assertRaises(HTTPException) as caught:
                run_test_data_space_connection(
                    DataSpaceConnectionTest(database_url=database_url)
                )
        self.assertEqual(caught.exception.status_code, 503)
        self.assertIn("连接失败", caught.exception.detail)
        self.assertNotIn("建表", caught.exception.detail)
        control = SessionLocal()
        try:
            self.assertIsNone(
                control.query(DataSpace)
                .filter(DataSpace.database_label.like("%/missing_db"))
                .one_or_none()
            )
        finally:
            control.close()

    def test_database_cannot_be_registered_twice(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "duplicate.db"
            database_url = f"sqlite+pysqlite:///{database_path.as_posix()}"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"唯一空间 {suffix}",
                    slug=f"unique-{suffix}",
                    database_url=database_url,
                )
            )
            try:
                with self.assertRaises(HTTPException) as caught:
                    run_test_data_space_connection(
                        DataSpaceConnectionTest(database_url=database_url)
                    )
                self.assertEqual(caught.exception.status_code, 409)
                self.assertIn("已登记", caught.exception.detail)
            finally:
                delete_data_space(space.id)

    def test_space_test_marks_schema_failure_separately(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            database_path = Path(temporary) / "schema-error.db"
            space = create_data_space(
                DataSpaceCreate(
                    name=f"结构失败空间 {suffix}",
                    slug=f"schema-error-{suffix}",
                    database_url=f"sqlite+pysqlite:///{database_path.as_posix()}",
                )
            )
            try:
                invalidate_space_cache(space.id)
                with mock.patch(
                    "app.space_api.initialize_space_database",
                    side_effect=RuntimeError("ALTER command denied"),
                ):
                    with self.assertRaises(HTTPException) as caught:
                        run_test_data_space(space.id)
                self.assertEqual(caught.exception.status_code, 409)
                control = SessionLocal()
                try:
                    stored = control.get(DataSpace, space.id)
                    self.assertIsNotNone(stored)
                    self.assertEqual(stored.status, "schema_error")
                    self.assertIn("权限", stored.last_error)
                finally:
                    control.close()
            finally:
                delete_data_space(space.id)

    def test_delete_space_keeps_target_database_and_transfers_default(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            first_path = Path(temporary) / "first.db"
            second_path = Path(temporary) / "second.db"
            first = create_data_space(
                DataSpaceCreate(
                    name=f"待删除空间 {suffix}",
                    slug=f"remove-first-{suffix}",
                    database_url=f"sqlite+pysqlite:///{first_path.as_posix()}",
                )
            )
            second = create_data_space(
                DataSpaceCreate(
                    name=f"保留空间 {suffix}",
                    slug=f"keep-second-{suffix}",
                    database_url=f"sqlite+pysqlite:///{second_path.as_posix()}",
                )
            )
            set_default_data_space(first.id)
            delete_data_space(first.id)

            self.assertTrue(first_path.exists())
            with closing(sqlite3.connect(first_path)) as connection:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    )
                }
            self.assertIn("datasets", tables)

            control = SessionLocal()
            try:
                self.assertIsNone(control.get(DataSpace, first.id))
                replacement = control.get(DataSpace, second.id)
                self.assertIsNotNone(replacement)
                self.assertEqual(
                    control.query(DataSpace)
                    .filter(DataSpace.is_default.is_(True))
                    .count(),
                    1,
                )
            finally:
                control.close()
            delete_data_space(second.id)

    def test_duplicate_space_name_is_rejected_after_normalization(self) -> None:
        suffix = uuid4().hex[:8]
        with tempfile.TemporaryDirectory() as temporary:
            first_path = Path(temporary) / "first.db"
            second_path = Path(temporary) / "second.db"
            first = create_data_space(
                DataSpaceCreate(
                    name=f"Navy Fleet {suffix}",
                    slug=f"navy-fleet-{suffix}",
                    database_url=f"sqlite+pysqlite:///{first_path.as_posix()}",
                )
            )
            try:
                with self.assertRaises(HTTPException) as caught:
                    create_data_space(
                        DataSpaceCreate(
                            name=f"  ＮＡＶＹ   ｆｌｅｅｔ {suffix}  ",
                            slug=f"navy-fleet-copy-{suffix}",
                            database_url=(
                                f"sqlite+pysqlite:///{second_path.as_posix()}"
                            ),
                        )
                    )
                self.assertEqual(caught.exception.status_code, 409)
                self.assertIn("名称已存在", str(caught.exception.detail))
                control = SessionLocal()
                try:
                    self.assertIsNone(
                        control.query(DataSpace)
                        .filter(DataSpace.slug == f"navy-fleet-copy-{suffix}")
                        .one_or_none()
                    )
                finally:
                    control.close()
            finally:
                delete_data_space(first.id)

    def test_runtime_rejects_sqlite_control_database(self) -> None:
        with mock.patch.object(database_module, "APP_ENV", "development"):
            with mock.patch.object(
                database_module,
                "ALLOW_SQLITE_DATABASE",
                False,
            ):
                with self.assertRaisesRegex(ValueError, "SQLite"):
                    validate_database_url("sqlite+pysqlite:////tmp/control.db")


if __name__ == "__main__":
    unittest.main()
