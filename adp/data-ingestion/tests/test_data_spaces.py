# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import tempfile
import unittest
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
from app.schemas import DataSpaceCreate
from app.space_api import create_data_space, set_default_data_space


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

    def test_runtime_rejects_sqlite_control_database(self) -> None:
        with mock.patch.object(database_module, "APP_ENV", "development"):
            with mock.patch.object(
                database_module,
                "ALLOW_SQLITE_DATABASE",
                False,
            ):
                with self.assertRaisesRegex(ValueError, "SQLite"):
                    validate_database_url(
                        "sqlite+pysqlite:////tmp/control.db"
                    )


if __name__ == "__main__":
    unittest.main()
