# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
import json
import shutil
import tempfile
import time
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy import func, inspect as sqlalchemy_inspect, select

from app.database import SessionLocal, init_database
from app.dataset_service import (
    create_dataset_record,
    prepare_excel_sheet_runs,
    selected_workbook_sheets,
)
from app.dataset_table_service import tables_for_dataset
from app.models import (
    AutoScanJob,
    DataAsset,
    DataSource,
    Dataset,
    DatasetTable,
    IngestionRun,
    StageRun,
)
from app.auto_scan import AutoScanScheduler
from app.main import app
from app.pipeline import run_pipeline
from app.record_storage import (
    count_dedicated_records,
    drop_dedicated_table,
    sample_dedicated_records,
)
from app.storage import storage


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class ExcelSheetSplitTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_sheet_selection_excludes_unselected_worksheets(self) -> None:
        path = PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx"
        selected = selected_workbook_sheets(
            path.name,
            path.read_bytes(),
            ["站点清单", "观测记录"],
        )

        self.assertEqual(
            [sheet["name"] for sheet in selected], ["站点清单", "观测记录"]
        )
        with self.assertRaisesRegex(ValueError, "不存在"):
            selected_workbook_sheets(
                path.name,
                path.read_bytes(),
                ["不存在的工作表"],
            )

    def test_each_selected_sheet_is_ingested_into_its_own_dataset_and_table(
        self,
    ) -> None:
        suffix = uuid4().hex[:10]
        db = SessionLocal()
        base = create_dataset_record(
            db,
            name=f"Excel 基础数据集 {suffix}",
            description="",
            data_type="tabular",
            upsert_keys=[],
        )
        path = PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx"
        content = path.read_bytes()
        datasets: list[Dataset] = []
        runs: list[IngestionRun] = []
        try:
            plans = prepare_excel_sheet_runs(
                db,
                base_dataset=base,
                filename=path.name,
                content=content,
                template_code="tabular_standard",
                source_id=None,
                space_id="default",
            )
            self.assertEqual(len(plans), 3)
            self.assertEqual(
                len({plan.table.physical_table for plan in plans}),
                3,
            )
            self.assertEqual(
                len({plan.dataset.id for plan in plans}),
                1,
            )
            self.assertEqual(plans[0].dataset.id, base.id)
            self.assertEqual(
                len({plan.run.source_path for plan in plans}),
                1,
                "sheet runs should share one stored workbook",
            )

            for plan in plans:
                runs.append(plan.run)
                run_pipeline(plan.run.id, "default")

            db.expire_all()
            for plan in plans:
                refreshed = db.get(DatasetTable, plan.table.id)
                self.assertIsNotNone(refreshed)
                metadata = refreshed.source_metadata or {}
                expected_rows = int(metadata["sheet_row_count"])
                self.assertEqual(
                    refreshed.record_count,
                    expected_rows,
                    msg=f"{metadata['sheet_name']} should not contain another sheet's rows",
                )
                records = sample_dedicated_records(
                    db.get_bind(),
                    refreshed.physical_table,
                    limit=10,
                )
                self.assertTrue(records)
                self.assertTrue(
                    all("__sheet_name" not in record["payload"] for record in records)
                )
                self.assertEqual(
                    records[0]["source_locator"]["sheet_name"],
                    metadata["sheet_name"],
                )

            self.assertEqual(
                db.get(Dataset, base.id).record_count,
                11,
            )
        finally:
            for run in runs:
                if run.source_path:
                    storage.delete(run.source_path)
                if run.artifact_path:
                    storage.delete(run.artifact_path)
                db.query(DataAsset).filter(DataAsset.run_id == run.id).delete(
                    synchronize_session=False
                )
                db.query(StageRun).filter(StageRun.run_id == run.id).delete(
                    synchronize_session=False
                )
                db.query(IngestionRun).filter(IngestionRun.id == run.id).delete(
                    synchronize_session=False
                )
            db.commit()
            for table in tables_for_dataset(
                db,
                base.id,
                create_default=False,
            ):
                drop_dedicated_table(db.connection(), table.physical_table)
            db.query(DatasetTable).filter(
                DatasetTable.dataset_id == base.id
            ).delete(synchronize_session=False)
            refreshed = db.get(Dataset, base.id)
            if refreshed is not None:
                if refreshed.physical_table:
                    drop_dedicated_table(
                        db.connection(),
                        refreshed.physical_table,
                    )
                db.delete(refreshed)
            db.commit()
            db.close()

    def test_workbooks_with_same_source_and_schema_reuse_table_and_skip_duplicate(
        self,
    ) -> None:
        suffix = uuid4().hex[:10]
        db = SessionLocal()
        base = create_dataset_record(
            db,
            name=f"Excel shared source {suffix}",
            description="",
            data_type="tabular",
            upsert_keys=[],
        )
        content = (PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx").read_bytes()
        runs: list[IngestionRun] = []
        datasets: list[Dataset] = []
        try:
            first_plans = prepare_excel_sheet_runs(
                db,
                base_dataset=base,
                filename=f"first-{suffix}.xlsx",
                content=content,
                template_code="tabular_standard",
                source_id=None,
                space_id="default",
                source_object="Shared source",
                sheet_names=["站点清单"],
            )
            second_plans = prepare_excel_sheet_runs(
                db,
                base_dataset=base,
                filename=f"second-{suffix}.xlsx",
                content=content,
                template_code="tabular_standard",
                source_id=None,
                space_id="default",
                source_object="Shared source",
                sheet_names=["站点清单"],
            )
            self.assertEqual(first_plans[0].dataset.id, base.id)
            self.assertEqual(second_plans[0].dataset.id, base.id)
            self.assertEqual(
                first_plans[0].table.id,
                second_plans[0].table.id,
            )
            self.assertTrue(second_plans[0].duplicate)
            runs.extend([first_plans[0].run, second_plans[0].run])
        finally:
            for run in runs:
                if run.source_path:
                    storage.delete(run.source_path)
                db.query(StageRun).filter(StageRun.run_id == run.id).delete(
                    synchronize_session=False
                )
                db.query(IngestionRun).filter(IngestionRun.id == run.id).delete(
                    synchronize_session=False
                )
            db.commit()
            for table in tables_for_dataset(
                db,
                base.id,
                create_default=False,
            ):
                drop_dedicated_table(db.connection(), table.physical_table)
            db.query(DatasetTable).filter(
                DatasetTable.dataset_id == base.id
            ).delete(synchronize_session=False)
            refreshed = db.get(Dataset, base.id)
            if refreshed is not None:
                if refreshed.physical_table:
                    drop_dedicated_table(
                        db.connection(),
                        refreshed.physical_table,
                    )
                db.delete(refreshed)
            db.commit()
            db.close()

    def test_api_creates_and_ingests_only_selected_sheets(self) -> None:
        suffix = uuid4().hex[:10]
        db = SessionLocal()
        base = create_dataset_record(
            db,
            name=f"Excel API 基准 {suffix}",
            description="",
            data_type="tabular",
            upsert_keys=[],
        )
        base_id = base.id
        path = PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx"
        created_run_ids: list[str] = []
        created_dataset_ids: list[str] = []
        try:
            with patch("app.auth.AUTH_ENABLED", False):
                with TestClient(app) as client:
                    response = client.post(
                        "/api/runs/excel-sheets",
                        headers={"x-data-ingestion-space": "default"},
                        data={
                            "dataset_id": base.id,
                            "template_code": "tabular_standard",
                            "sheet_names": json.dumps(
                                ["站点清单", "观测记录"],
                                ensure_ascii=False,
                            ),
                        },
                        files={
                            "file": (
                                path.name,
                                path.read_bytes(),
                                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                            )
                        },
                    )
            self.assertEqual(response.status_code, 200, response.text)
            items = response.json()["items"]
            self.assertEqual(len(items), 2)
            self.assertEqual(
                [item["table"]["display_name"] for item in items],
                [
                    "taiwan_marine_multi_sheet_站点清单",
                    "taiwan_marine_multi_sheet_观测记录",
                ],
            )
            self.assertEqual(
                {item["dataset"]["id"] for item in items},
                {base.id},
            )
            created_dataset_ids = [base.id]
            created_table_ids = [item["table"]["id"] for item in items]
            created_run_ids = [item["run"]["id"] for item in items]
            deadline = time.monotonic() + 10
            counts: dict[str, int] = {}
            while time.monotonic() < deadline:
                db.rollback()
                runs = [db.get(IngestionRun, run_id) for run_id in created_run_ids]
                counts = {
                    table_id: db.get(DatasetTable, table_id).record_count
                    for table_id in created_table_ids
                }
                if all(
                    run is not None
                    and run.status in {"success", "failed", "failure", "cancelled"}
                    for run in runs
                ) and list(counts.values()) == [4, 5]:
                    break
                time.sleep(0.05)
            self.assertEqual(list(counts.values()), [4, 5])
            physical_tables = {
                db.get(DatasetTable, table_id).physical_table
                for table_id in created_table_ids
            }
            with patch("app.auth.AUTH_ENABLED", False):
                with TestClient(app) as client:
                    deleted = client.delete(
                        f"/api/datasets/{base.id}",
                        headers={"x-data-ingestion-space": "default"},
                        params={
                            "permanent": True,
                            "reason": "测试清理",
                            "confirm": True,
                        },
                    )
            self.assertEqual(deleted.status_code, 204, deleted.text)
            db.expire_all()
            self.assertIsNone(db.get(Dataset, base_id))
            self.assertEqual(
                db.scalar(
                    select(func.count(DatasetTable.id)).where(
                        DatasetTable.id.in_(created_table_ids)
                    )
                ),
                0,
            )
            remaining_tables = set(sqlalchemy_inspect(db.get_bind()).get_table_names())
            self.assertFalse(physical_tables & remaining_tables)
            self.assertEqual(
                db.scalar(
                    select(func.count(IngestionRun.id)).where(
                        IngestionRun.id.in_(created_run_ids)
                    )
                ),
                0,
            )
        finally:
            for run_id in created_run_ids:
                run = db.get(IngestionRun, run_id)
                if run is not None:
                    if run.source_path:
                        storage.delete(run.source_path)
                    if run.artifact_path:
                        storage.delete(run.artifact_path)
                    db.query(DataAsset).filter(DataAsset.run_id == run_id).delete(
                        synchronize_session=False
                    )
                    db.query(StageRun).filter(StageRun.run_id == run_id).delete(
                        synchronize_session=False
                    )
                    db.delete(run)
            db.commit()
            for table_id in locals().get("created_table_ids", []):
                table = db.get(DatasetTable, table_id)
                if table is not None:
                    drop_dedicated_table(db.connection(), table.physical_table)
            for dataset_id in [base_id, *created_dataset_ids]:
                dataset = db.get(Dataset, dataset_id)
                if dataset is None:
                    continue
                if dataset.physical_table:
                    drop_dedicated_table(db.connection(), dataset.physical_table)
                db.delete(dataset)
            db.commit()
            db.close()

    def test_file_source_scan_creates_tables_in_one_dataset(self) -> None:
        suffix = uuid4().hex[:10]
        root = Path(tempfile.mkdtemp(prefix="excel-sheet-source-"))
        shutil.copy2(
            PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx",
            root / "taiwan_marine_multi_sheet.xlsx",
        )
        db = SessionLocal()
        base = create_dataset_record(
            db,
            name=f"Excel source basis {suffix}",
            description="",
            data_type="tabular",
            upsert_keys=[],
        )
        source = DataSource(
            name=f"Excel source {suffix}",
            source_type="local_dir",
            config={"path": str(root)},
        )
        db.add(source)
        db.flush()
        job = AutoScanJob(
            name=f"Excel scan {suffix}",
            source_id=source.id,
            dataset_id=base.id,
            template_code="auto",
            scan_type="local",
            path=str(root),
            file_pattern="*.xlsx",
            enabled=True,
        )
        db.add(job)
        db.commit()
        created_table_ids: list[str] = []
        created_run_ids: list[str] = []
        try:
            with patch("app.auto_scan.MCP_ALLOWED_ROOTS", [str(root)]):
                AutoScanScheduler()._scan_local(db, job, source, "default")
            db.expire_all()
            created_table_ids = [
                str(value)
                for value in (job.scan_state or {}).get("table_ids", [])
                if isinstance(value, str)
            ]
            self.assertEqual(len(created_table_ids), 3)
            self.assertEqual(db.get(Dataset, base.id).record_count, 11)
            self.assertFalse((job.scan_state or {}).get("sheet_dataset_ids"))
            tables = [
                db.get(DatasetTable, table_id)
                for table_id in created_table_ids
            ]
            self.assertEqual(
                sorted(item.record_count for item in tables),
                [2, 4, 5],
            )
            self.assertTrue(
                all(item.dataset_id == base.id for item in tables)
            )
            created_run_ids = list(
                db.scalars(
                    select(IngestionRun.id).where(
                        IngestionRun.dataset_id == base.id
                    )
                ).all()
            )
            self.assertEqual(len(created_run_ids), 3)
        finally:
            for run_id in created_run_ids:
                run = db.get(IngestionRun, run_id)
                if run is not None:
                    if run.source_path:
                        storage.delete(run.source_path)
                    if run.artifact_path:
                        storage.delete(run.artifact_path)
                    db.query(DataAsset).filter(DataAsset.run_id == run_id).delete(
                        synchronize_session=False
                    )
                    db.query(StageRun).filter(StageRun.run_id == run_id).delete(
                        synchronize_session=False
                    )
                    db.delete(run)
            db.commit()
            for table in tables_for_dataset(
                db,
                base.id,
                create_default=False,
            ):
                drop_dedicated_table(db.connection(), table.physical_table)
            db.query(DatasetTable).filter(
                DatasetTable.dataset_id == base.id
            ).delete(synchronize_session=False)
            dataset = db.get(Dataset, base.id)
            if dataset is not None:
                if dataset.physical_table:
                    drop_dedicated_table(
                        db.connection(),
                        dataset.physical_table,
                    )
                db.delete(dataset)
            db.delete(job)
            db.delete(source)
            db.commit()
            db.close()
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
