# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
import io

from app.file_inspector import inspect_file
from app.pipeline import extract_rows
from app.tabular_plan import SheetParsePlan, parse_tabular_rows


class TabularPlanTest(unittest.TestCase):
    def test_detects_title_preamble_and_real_header(self) -> None:
        inspection = inspect_file(
            "ports.csv",
            (
                "军港\n"
                "军港定位、行政区、区位说明与页面所列驻港数量。\n"
                "军港ID,军港名称,简称,纬度,经度,行政区,区位说明,驻港数量\n"
                "1,甲港,甲,1,2,某区,说明,3\n"
            ).encode("utf-8"),
        )

        self.assertEqual(inspection["header_row"], 3)
        self.assertEqual(inspection["data_start_row"], 4)
        self.assertEqual(inspection["sheet_title"], "军港")
        self.assertEqual(
            inspection["preamble_text"],
            ["军港定位、行政区、区位说明与页面所列驻港数量。"],
        )
        self.assertEqual(inspection["columns"][0], "军港ID")
        self.assertEqual(inspection["metadata"]["row_count"], 1)

    def test_no_header_keeps_first_row_as_data(self) -> None:
        parsed = parse_tabular_rows(
            [
                (1, ["Alice", 27, "A"]),
                (2, ["Bob", 31, "B"]),
            ],
            SheetParsePlan(header_mode="none"),
        )

        self.assertEqual(parsed["columns"], ["column_1", "column_2", "column_3"])
        self.assertEqual(parsed["rows"][0]["column_1"], "Alice")
        self.assertEqual(len(parsed["rows"]), 2)

    def test_manual_header_and_pipeline_share_the_same_plan(self) -> None:
        content = "说明\nid,value\n1,one\n2,two\n".encode("utf-8")
        plan = SheetParsePlan(
            sheet_name="items.csv",
            header_mode="manual",
            header_row=2,
        )
        inspection = inspect_file(
            "items.csv",
            content,
            sheet_plans={"items.csv": plan.as_dict()},
        )
        context = {
            "parse_plan": plan.as_dict(),
            "sheet_name": "items.csv",
        }
        rows, metadata, _ = extract_rows(
            "csv",
            content,
            source_context=context,
            include_sheet_markers=False,
        )

        self.assertEqual(inspection["columns"], ["id", "value"])
        self.assertEqual(rows, inspection["rows"])
        self.assertEqual(metadata["row_count"], inspection["metadata"]["row_count"])

    def test_invalid_manual_row_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "表头行号"):
            SheetParsePlan.from_value(
                {"header_mode": "manual", "header_row": 0}
            )

    def test_excel_merged_ranges_participate_in_header_scoring(self) -> None:
        from openpyxl import Workbook

        workbook = Workbook()
        sheet = workbook.active
        sheet.title = "军港"
        sheet["A1"] = "军港"
        sheet.merge_cells("A1:C1")
        sheet["A2"] = "军港ID"
        sheet.merge_cells("A2:A3")
        sheet["B2"] = "位置"
        sheet.merge_cells("B2:C2")
        sheet["B3"] = "名称"
        sheet["C3"] = "数量"
        sheet.append([1, "甲港", 3])
        output = io.BytesIO()
        workbook.save(output)

        inspection = inspect_file("merged.xlsx", output.getvalue())
        title_candidate = next(
            item
            for item in inspection["header_candidates"]
            if item["row_number"] == 1
        )

        self.assertGreater(title_candidate["merged_score"], 0)
        self.assertGreater(title_candidate["merged_cell_count"], 0)
        self.assertGreater(
            inspection["sheets"][0]["metadata"]["merged_cell_count"],
            0,
        )


if __name__ == "__main__":
    unittest.main()
