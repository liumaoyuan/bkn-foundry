# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch

from app.file_inspector import inspect_file


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class FileInspectorTest(unittest.TestCase):
    def test_inspects_csv_fixture(self) -> None:
        path = PROJECT_ROOT / "taiwan_marine_observations.csv"
        inspection = inspect_file(path.name, path.read_bytes())

        self.assertEqual(inspection["file_type"], "csv")
        self.assertEqual(inspection["recommended_pipeline"], "tabular_standard")
        self.assertEqual(inspection["preview_type"], "table")
        self.assertTrue(inspection["columns"])
        self.assertTrue(inspection["rows"])

    def test_txt_is_routed_to_the_standard_document_pipeline(self) -> None:
        inspection = inspect_file("report.md", "舰艇活动记录".encode("utf-8"))

        self.assertEqual(inspection["file_type"], "txt")
        self.assertEqual(inspection["recommended_pipeline"], "document_standard")

    def test_rejects_tabular_files_above_configured_row_limit(self) -> None:
        with patch("app.file_inspector.MAX_TABULAR_ROWS", 2):
            with self.assertRaisesRegex(ValueError, "超过 2 行限制"):
                inspect_file(
                    "large.csv",
                    b"id,name\n1,alpha\n2,beta\n3,gamma\n",
                )

    def test_csv_cleaning_deduplicates_headers_and_drops_blank_rows(self) -> None:
        inspection = inspect_file(
            "cleaning.csv",
            b" name ,,name\n  Alice  ,   ,A\n, ,   \nBob,27,B\n",
        )

        self.assertEqual(inspection["columns"], ["name", "column_2", "name_2"])
        self.assertEqual(inspection["metadata"]["row_count"], 2)
        self.assertEqual(len(inspection["rows"]), 2)
        self.assertEqual(inspection["rows"][0]["name"], "Alice")
        self.assertEqual(inspection["rows"][0]["name_2"], "A")
        self.assertEqual(inspection["rows"][1]["name"], "Bob")

    def test_csv_inspection_counts_all_rows_with_bounded_sample(self) -> None:
        content = "id,name\n" + "".join(
            f"{index},name-{index}\n" for index in range(100)
        )

        inspection = inspect_file("large.csv", content.encode())

        self.assertEqual(inspection["metadata"]["row_count"], 100)
        self.assertEqual(inspection["metadata"]["row_limit"], 500000)
        self.assertEqual(len(inspection["rows"]), 20)

    def test_csv_inspection_warns_near_row_limit(self) -> None:
        content = "id,name\n" + "".join(f"{index},name-{index}\n" for index in range(8))
        with patch("app.file_inspector.MAX_TABULAR_ROWS", 10):
            inspection = inspect_file("near-limit.csv", content.encode())

        self.assertTrue(
            any("接近单文件 10 行限制" in warning for warning in inspection["warnings"])
        )

    def test_inspects_all_excel_sheets(self) -> None:
        path = PROJECT_ROOT / "taiwan_marine_multi_sheet.xlsx"
        inspection = inspect_file(path.name, path.read_bytes())

        self.assertEqual(inspection["file_type"], "excel")
        self.assertEqual(inspection["recommended_pipeline"], "tabular_standard")
        self.assertEqual(
            inspection["metadata"]["sheet_count"],
            len(inspection["sheets"]),
        )
        self.assertGreater(len(inspection["sheets"]), 1)
        self.assertTrue(all(sheet["columns"] for sheet in inspection["sheets"]))

    def test_excel_inspection_counts_rows_without_retaining_workbook_rows(self) -> None:
        from openpyxl import Workbook

        workbook = Workbook()
        sheet = workbook.active
        sheet.append(["id", "name"])
        for index in range(120):
            sheet.append([index, f"name-{index}"])
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "inspection-large.xlsx"
            try:
                workbook.save(output)
                inspection = inspect_file(output.name, output.read_bytes())
            finally:
                workbook.close()

        self.assertEqual(inspection["metadata"]["total_row_count"], 120)
        self.assertEqual(inspection["sheets"][0]["metadata"]["row_limit"], 500000)
        self.assertEqual(len(inspection["rows"]), 20)

    def test_legacy_office_formats_are_rejected_with_conversion_guidance(self) -> None:
        with self.assertRaisesRegex(ValueError, r"\.xlsx"):
            inspect_file("legacy.xls", b"legacy")
        with self.assertRaisesRegex(ValueError, r"\.docx"):
            inspect_file("legacy.doc", b"legacy")

    def test_inspection_cache_reuses_result_and_returns_isolated_copy(self) -> None:
        from app import file_inspector

        content = b"id,name\n1,alpha\n2,beta\n"
        with patch.object(
            file_inspector,
            "inspect_csv",
            wraps=file_inspector.inspect_csv,
        ) as inspect_csv:
            first = inspect_file("inspection-cache-only.csv", content)
            first["metadata"]["mutated"] = True
            second = inspect_file("inspection-cache-only.csv", content)

        self.assertEqual(inspect_csv.call_count, 1)
        self.assertNotIn("mutated", second["metadata"])
        self.assertEqual(len(second["rows"]), 2)
