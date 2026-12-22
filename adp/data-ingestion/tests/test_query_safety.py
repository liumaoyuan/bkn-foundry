from __future__ import annotations

import unittest

from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base, Dataset, IngestionRun
from app.query_safety import count_models, ordered_models


class QuerySafetyTest(unittest.TestCase):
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
        self.dataset = Dataset(
            id="query-safety-dataset",
            name="查询安全测试",
            slug="query-safety",
            data_type="tabular",
        )
        self.db.add(self.dataset)
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_ordered_rows_do_not_sort_large_json_payload(self) -> None:
        self.db.add(
            IngestionRun(
                dataset_id=self.dataset.id,
                template_code="tabular_standard",
                original_name="large.json",
                source_context={"payload": "x" * 500_000},
                status="success",
            )
        )
        self.db.commit()
        captured: list[str] = []

        def capture_sql(
            _connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ) -> None:
            captured.append(statement)

        event.listen(self.engine, "before_cursor_execute", capture_sql)
        try:
            rows = ordered_models(
                self.db,
                select(IngestionRun).where(
                    IngestionRun.dataset_id == self.dataset.id
                ),
                model=IngestionRun,
                order_by=(IngestionRun.created_at.desc(),),
                limit=10,
            )
            count = count_models(
                self.db,
                select(IngestionRun).where(
                    IngestionRun.dataset_id == self.dataset.id
                ),
                model=IngestionRun,
            )
        finally:
            event.remove(self.engine, "before_cursor_execute", capture_sql)

        self.assertEqual(len(rows), 1)
        self.assertEqual(count, 1)
        ordered_queries = [
            statement
            for statement in captured
            if " ORDER BY " in f" {' '.join(statement.split())} ".upper()
        ]
        self.assertEqual(len(ordered_queries), 1)
        selected_columns = (
            f" {' '.join(ordered_queries[0].split())} "
            .upper()
            .split(" FROM ", 1)[0]
        )
        self.assertIn("INGESTION_RUNS.ID", selected_columns)
        self.assertNotIn("SOURCE_CONTEXT", selected_columns)
        count_query = next(
            statement
            for statement in captured
            if "COUNT(" in statement.upper()
            and "INGESTION_RUNS" in statement.upper()
        )
        self.assertNotIn("SOURCE_CONTEXT", count_query.upper())


if __name__ == "__main__":
    unittest.main()
