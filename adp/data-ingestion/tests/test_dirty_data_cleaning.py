from __future__ import annotations

import unittest

import numpy as np
from PIL import Image, ImageDraw

from app.cleaning import (
    clean_extracted_text,
    clean_records,
    infer_cleaning_rules,
    resolve_cleaning_rules,
)
from app.ocr_preprocessing import (
    analyze_image_quality,
    choose_better_ocr_lines,
    extract_ocr_fields,
    preprocess_ocr_image,
    reconstruct_ocr_tables,
)
from app.pipeline import _canonical_reference_value
from app.dataset_table_service import infer_table_field_schema


def _cleaned(
    rows: list[dict],
    *,
    field_schema: list[dict] | None = None,
    reference_rows: list[dict] | None = None,
    reference_values: dict[str, set[str]] | None = None,
    primary_key_fields: list[str] | None = None,
    config: dict | None = None,
):
    base = resolve_cleaning_rules()
    if config:
        base.update(config)
    inferred = infer_cleaning_rules(
        rows,
        config=base,
        field_schema=field_schema or [],
        primary_key_fields=primary_key_fields or [],
        reference_rows=reference_rows or [],
    )
    return clean_records(
        rows,
        config=inferred,
        raw_rows=rows,
        reference_values=reference_values,
        reference_rows=reference_rows,
    )


class DirtyDataCleaningTest(unittest.TestCase):
    def test_numeric_name_hint_does_not_coerce_unit_text_columns(self) -> None:
        rows = [
            {"id": "S18", "length": "64.41公尺", "displacement": 738},
            {"id": "S17", "length": "306呎", "displacement": 1800},
            {"id": "S16", "length": "153公尺、宽:23公尺", "displacement": 10600},
        ]

        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 3)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertNotIn(
            result.config["field_types"].get("length"),
            {"integer", "number"},
        )
        self.assertEqual(
            [row["length"] for row in result.rows],
            ["64.41公尺", "306呎", "153公尺、宽:23公尺"],
        )

    def test_explicit_text_schema_overrides_numeric_name_hint(self) -> None:
        result = _cleaned(
            [{"id": "S18", "length": "64.41公尺"}],
            field_schema=[{"name": "length", "data_type": "string"}],
        )

        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertNotIn(
            result.config["field_types"].get("length"),
            {"integer", "number"},
        )
        self.assertEqual(result.rows[0]["length"], "64.41公尺")

    def test_date_and_boolean_hints_require_value_evidence(self) -> None:
        rows = [
            {"id": "A1", "created_at": "2026-12-18", "is_active": "yes"},
            {"id": "A2", "created_at": "unknown", "is_active": "unknown"},
            {"id": "A3", "created_at": "待补充", "is_active": "待定"},
            {"id": "A4", "created_at": "-", "is_active": "maybe"},
        ]

        result = _cleaned(rows)

        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertNotIn("created_at", result.config["field_types"])
        self.assertNotIn("is_active", result.config["field_types"])
        self.assertEqual(result.rows[1]["created_at"], "unknown")
        self.assertEqual(result.rows[1]["is_active"], "unknown")

    def test_required_inference_allows_columns_with_observed_null_values(self) -> None:
        rows = [
            {"id": "S18", "home_port_name": "基隆港"},
            {"id": "S17", "home_port_name": "左营军港"},
            {"id": "S16", "home_port_name": "左营军港"},
            {"id": "S03", "home_port_name": None},
        ]

        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 4)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertNotIn("home_port_name", result.config["required_fields"])

    def test_enum_level_column_with_stock_prefix_keeps_text_values(self) -> None:
        rows = [
            {"inventory_id": "INV001", "stock_level": "normal"},
            {"inventory_id": "INV002", "stock_level": "low"},
            {"inventory_id": "INV003", "stock_level": "out_of_stock"},
        ]

        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 3)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertNotIn(
            result.config["field_types"].get("stock_level"),
            {"integer", "number"},
        )
        self.assertEqual(
            [row["stock_level"] for row in result.rows],
            ["normal", "low", "out_of_stock"],
        )

    def test_clean_data_without_date_columns_is_accepted(self) -> None:
        rows = [
            {"id": "A1", "name": "alpha", "amount": "12.50"},
            {"id": "A2", "name": "beta", "amount": "13"},
        ]
        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 2)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertEqual(result.rows[0]["amount"], 12.5)
        self.assertEqual(result.config["field_types"]["amount"], "number")
        self.assertIn("id", result.config["required_fields"])
        self.assertFalse(
            any(
                "date" in str(field).casefold()
                for field in result.config["required_fields"]
            )
        )

    def test_numeric_date_boolean_and_fullwidth_cleaning(self) -> None:
        rows = [
            {
                "id": "A1",
                "amount": "¥1,299.00",
                "adjustment": "(50.25)",
                "created_at": "2026/12/18 09:00",
                "is_active": "是",
            },
            {
                "id": "A2",
                "amount": "￥12元",
                "adjustment": "2,000",
                "created_at": "2026.12.18",
                "is_active": "N",
            },
            {
                "id": "A3",
                "amount": "NaN",
                "adjustment": "inf",
                "created_at": "2026-02-30 10:00",
                "is_active": "maybe",
            },
            {
                "id": "A4",
                "amount": "-1",
                "adjustment": 0,
                "created_at": "2026年12月18日",
                "is_active": "1",
            },
        ]
        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 2)
        self.assertEqual(result.stats["rejected_count"], 2)
        self.assertEqual(result.rows[0]["amount"], 1299.0)
        self.assertEqual(result.rows[0]["adjustment"], -50.25)
        self.assertEqual(result.rows[0]["is_active"], True)
        self.assertTrue(result.rows[0]["created_at"].startswith("2026-12-18"))
        self.assertEqual(result.rows[1]["amount"], 12.0)
        self.assertEqual(result.rows[1]["adjustment"], 2000.0)
        self.assertIs(result.rows[1]["is_active"], False)

        rejected_codes = {
            error["code"]
            for rejected in result.rejected_rows
            for error in rejected["errors"]
        }
        self.assertIn("type_conversion_failed", rejected_codes)
        self.assertIn("range_min_invalid", rejected_codes)
        self.assertEqual(result.config["field_types"]["amount"], "number")
        self.assertEqual(result.config["field_types"]["created_at"], "datetime")
        self.assertEqual(result.config["field_types"]["is_active"], "boolean")

    def test_unique_required_enum_foreign_key_and_duplicate_cleaning(
        self,
    ) -> None:
        reference = [
            {
                "order_id": "REF1",
                "order_no": "SO-REF",
                "customer_id": "C1",
                "order_amount": 100,
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "REF2",
                "order_no": "SO-REF-2",
                "customer_id": "C1",
                "order_amount": 120,
                "status": "已签收",
                "created_at": "2026-12-01 11:00",
            },
        ]
        rows = [
            {
                "order_id": "O1",
                "order_no": "SO1",
                "customer_id": "C1",
                "order_amount": "100.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O1",
                "order_no": "SO1",
                "customer_id": "C1",
                "order_amount": "100.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O2",
                "order_no": "SO1",
                "customer_id": "C1",
                "order_amount": "120.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O3",
                "order_no": "SO3",
                "customer_id": "C404",
                "order_amount": "50.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O4",
                "order_no": "SO4",
                "customer_id": "C1",
                "order_amount": "50.00",
                "status": "派送中",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O5",
                "order_no": "",
                "customer_id": "C1",
                "order_amount": "50.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
            {
                "order_id": "O6",
                "order_no": "SO6",
                "customer_id": "C1",
                "order_amount": "50.00",
                "status": "已支付",
                "created_at": "2026-12-01 10:00",
            },
        ]
        result = _cleaned(
            rows,
            reference_rows=reference,
            reference_values={"customer_id": {"c1"}},
            primary_key_fields=["order_id"],
            config={
                "deduplicate_rows": True,
                "unique_keys": [["order_id"], ["order_no"]],
                "foreign_keys": {
                    "customer_id": {
                        "table": "customer",
                        "column": "customer_id",
                    }
                },
            },
        )

        self.assertEqual(result.stats["output_rows"], 3)
        self.assertEqual(result.stats["duplicate_rows"], 1)
        self.assertEqual(result.stats["rejected_count"], 3)
        self.assertGreater(result.stats["warning_count"], 0)
        codes = {
            error["code"]
            for rejected in result.rejected_rows
            for error in rejected["errors"]
        }
        self.assertTrue(
            {
                "unique_key_conflict",
                "foreign_key_violation",
                "required_field_missing",
            }.issubset(codes)
        )
        self.assertNotIn("enum_value_invalid", codes)

    def test_inventory_composite_key_zero_stock_and_cross_field_rules(
        self,
    ) -> None:
        rows = [
            {
                "inventory_id": "INV1",
                "product_id": "P1",
                "warehouse_id": "W1",
                "available_quantity": "0",
                "reserved_quantity": "1",
            },
            {
                "inventory_id": "INV2",
                "product_id": "P1",
                "warehouse_id": "W1",
                "available_quantity": "5",
                "reserved_quantity": "0",
            },
            {
                "inventory_id": "INV3",
                "product_id": "P2",
                "warehouse_id": "W1",
                "available_quantity": "2",
                "reserved_quantity": "9",
            },
            {
                "inventory_id": "INV4",
                "product_id": "P2",
                "warehouse_id": "W2",
                "available_quantity": "-5",
                "reserved_quantity": "0",
            },
            {
                "inventory_id": "INV5",
                "product_id": "P2",
                "warehouse_id": "W3",
                "available_quantity": "１２",
                "reserved_quantity": "0",
            },
            {
                "inventory_id": "INV6",
                "product_id": "P2",
                "warehouse_id": "W4",
                "available_quantity": "5.5",
                "reserved_quantity": "0",
            },
            {
                "inventory_id": "",
                "product_id": "P3",
                "warehouse_id": "W1",
                "available_quantity": "3",
                "reserved_quantity": "0",
            },
        ]
        reference = [
            {
                "inventory_id": "REF1",
                "product_id": "P9",
                "warehouse_id": "W9",
                "available_quantity": 0,
                "reserved_quantity": 1,
            }
        ]
        result = _cleaned(
            rows,
            reference_rows=reference,
            primary_key_fields=["inventory_id"],
            config={
                "unique_keys": [
                    ["inventory_id"],
                    ["product_id", "warehouse_id"],
                ]
            },
        )

        self.assertEqual(result.stats["output_rows"], 2)
        self.assertEqual(result.stats["rejected_count"], 5)
        self.assertEqual(result.rows[0]["available_quantity"], 0)
        self.assertEqual(result.rows[1]["available_quantity"], 12)
        compare_rule = next(
            rule
            for rule in result.config["cross_field_rules"]
            if rule.get("type") == "compare"
        )
        self.assertTrue(compare_rule.get("allow_left_zero"))
        codes = {
            error["code"]
            for rejected in result.rejected_rows
            for error in rejected["errors"]
        }
        self.assertIn("cross_field_compare_invalid", codes)
        self.assertIn("unique_key_conflict", codes)
        self.assertIn("type_conversion_failed", codes)

        inferred_without_reference = infer_cleaning_rules(
            rows,
            config=resolve_cleaning_rules(),
            field_schema=[],
            primary_key_fields=["inventory_id"],
            reference_rows=[],
        )
        self.assertTrue(
            any(
                rule.get("type") == "compare"
                and rule.get("allow_left_zero")
                for rule in inferred_without_reference["cross_field_rules"]
            )
        )

    def test_status_time_rules_compare_mixed_datetime_formats(self) -> None:
        rows = [
            {
                "shipment_no": "S1",
                "status": "已签收",
                "shipped_at": "2026-12-16T10:00:00+08:00",
                "signed_at": "2026-12-16 09:00:00",
            },
            {
                "shipment_no": "S2",
                "status": "已签收",
                "shipped_at": "2026-12-16 10:00",
                "signed_at": "2026-12-16 09:00",
            },
            {
                "shipment_no": "S3",
                "status": "已签收",
                "shipped_at": "2026-12-16 10:00",
                "signed_at": "",
            },
            {
                "shipment_no": "S4",
                "status": "运输中",
                "shipped_at": "2026-12-16 10:00",
                "signed_at": "2026-12-16 11:00",
            },
        ]
        result = _cleaned(rows)

        self.assertEqual(result.stats["output_rows"], 1)
        self.assertEqual(result.stats["rejected_count"], 3)
        rejected_codes = [
            {error["code"] for error in rejected["errors"]}
            for rejected in result.rejected_rows
        ]
        self.assertIn("cross_field_time_order_invalid", rejected_codes[0])
        self.assertIn("cross_field_required_missing", rejected_codes[1])
        self.assertIn("cross_field_forbidden_value", rejected_codes[2])

    def test_reference_unique_key_allows_primary_updates_and_rejects_other_rows(
        self,
    ) -> None:
        reference = [
            {"id": "1", "sku": "SKU-1", "title": "Old"},
            {"id": "2", "sku": "SKU-2", "title": "Other"},
        ]
        updated = _cleaned(
            [{"id": "1", "sku": "SKU-1", "title": "Updated"}],
            reference_rows=reference,
            primary_key_fields=["id"],
            config={"unique_keys": [["id"], ["sku"]]},
        )

        self.assertEqual(updated.stats["output_rows"], 1)
        self.assertEqual(updated.rows[0]["title"], "Updated")
        self.assertEqual(updated.stats["rejected_count"], 0)

        conflict = _cleaned(
            [{"id": "3", "sku": "SKU-1", "title": "Conflict"}],
            reference_rows=reference,
            primary_key_fields=["id"],
            config={"unique_keys": [["id"], ["sku"]]},
        )
        self.assertEqual(conflict.stats["output_rows"], 0)
        self.assertEqual(conflict.stats["rejected_count"], 1)
        issue = conflict.rejected_rows[0]["errors"][0]
        self.assertEqual(issue["code"], "unique_key_conflict")
        self.assertEqual(issue["conflict_scope"], "已有目标表记录")

    def test_single_reference_enum_value_warns_instead_of_rejecting_new_value(
        self,
    ) -> None:
        result = _cleaned(
            [
                {
                    "order_id": "O1",
                    "status": "派送中",
                    "created_at": "2026-12-01 10:00",
                }
            ],
            reference_rows=[
                {
                    "order_id": "REF",
                    "status": "已支付",
                    "created_at": "2026-12-01 10:00",
                }
            ],
            primary_key_fields=["order_id"],
        )

        self.assertEqual(result.stats["output_rows"], 1)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertEqual(result.stats["warning_count"], 1)
        self.assertEqual(
            result.rows[0]["status"],
            "派送中",
        )

    def test_multiple_reference_enum_values_warn_instead_of_rejecting_new_value(
        self,
    ) -> None:
        result = _cleaned(
            [
                {
                    "warehouse_id": "WH002",
                    "warehouse_type": "前置仓",
                    "status": "正常",
                }
            ],
            reference_rows=[
                {
                    "warehouse_id": "WH001",
                    "warehouse_type": "中心仓",
                    "status": "正常",
                },
                {
                    "warehouse_id": "WH003",
                    "warehouse_type": "区域仓",
                    "status": "停用",
                },
            ],
            primary_key_fields=["warehouse_id"],
        )

        self.assertEqual(result.stats["output_rows"], 1)
        self.assertEqual(result.stats["rejected_count"], 0)
        self.assertEqual(
            result.rows[0]["warehouse_type"],
            "前置仓",
        )
        self.assertGreater(result.stats["warning_count"], 0)

    def test_document_cleaning_deduplicates_paragraphs_dates_and_tables(
        self,
    ) -> None:
        text = (
            "标题\r\n\r\n"
            "统计周期：2026/12/14 - 12/20，更新：2026.12.18，"
            "补充：12月18日。\r\n\r\n"
            "重复段落需要保留一份。\r\n\r\n"
            "重复段落需要保留一份。\r\n\r\n"
            "|指标|数值|\r\n|---|---:|\r\n|订单总数|30|\r\n\x00"
        )
        cleaned, stats = clean_extracted_text(text)

        self.assertEqual(stats["removed_duplicate_paragraphs"], 1)
        self.assertEqual(cleaned.count("重复段落需要保留一份。"), 1)
        self.assertIn("2026-12-14 - 2026-12-20", cleaned)
        self.assertIn("2026-12-18", cleaned)
        self.assertIn("| 指标 | 数值 |", cleaned)
        self.assertIn("| --- | ---: |", cleaned)
        self.assertNotIn("\x00", cleaned)

    def test_ocr_table_reconstruction_fields_and_preprocessing(self) -> None:
        lines = [
            {"text": "商品", "x": 120, "y": 100, "height": 30, "score": 0.98},
            {"text": "数量", "x": 420, "y": 101, "height": 30, "score": 0.97},
            {"text": "手机", "x": 120, "y": 160, "height": 30, "score": 0.96},
            {"text": "2", "x": 420, "y": 161, "height": 30, "score": 0.95},
            {"text": "耳机", "x": 120, "y": 220, "height": 30, "score": 0.94},
            {"text": "1", "x": 420, "y": 221, "height": 30, "score": 0.93},
            {"text": "订单号：SO1", "x": 120, "y": 300, "height": 30, "score": 0.95},
        ]
        layout = reconstruct_ocr_tables(lines, width=800, height=600)

        self.assertEqual(layout["row_count"], 3)
        self.assertEqual(layout["tables"][0]["rows"][0], ["商品", "数量"])
        self.assertIn("| 商品 | 数量 |", layout["markdown"])
        self.assertEqual(
            extract_ocr_fields(lines)["订单号"],
            "SO1",
        )

        array = np.zeros((500, 900, 3), dtype=np.uint8)
        array[:] = 245
        array[300:, :, :] = 205
        image = Image.fromarray(array)
        draw = ImageDraw.Draw(image)
        for offset in range(5):
            draw.rectangle(
                (40, 80 + offset * 55, 840, 92 + offset * 55),
                fill=(20, 20, 20),
            )
        before = analyze_image_quality(image)
        enhanced, details = preprocess_ocr_image(image)
        self.assertIn("uneven_illumination", before["issues"])
        self.assertTrue(details["applied"])
        self.assertIn("bilateral_denoise", details["steps"])
        self.assertIn("background_normalize", details["steps"])
        self.assertLess(
            details["quality_after"]["illumination_range"],
            before["illumination_range"],
        )
        enhanced.close()
        image.close()

        original = [{"text": "模糊结果", "score": 0.5}]
        improved = [{"text": "清晰结果", "score": 0.98}]
        selected, source = choose_better_ocr_lines(original, improved)
        self.assertEqual(source, "enhanced")
        self.assertEqual(selected, improved)

    def test_numeric_reference_key_preserves_zero(self) -> None:
        self.assertEqual(_canonical_reference_value(0), "0")
        self.assertEqual(_canonical_reference_value(1.0), "1")
        self.assertEqual(_canonical_reference_value(None), "")

    def test_schema_inference_ignores_minority_dirty_values(self) -> None:
        fields = infer_table_field_schema(
            ["product_id", "price", "created_at"],
            [
                {
                    "product_id": "P1",
                    "price": 10.5,
                    "created_at": "2026/12/18 09:00",
                },
                {
                    "product_id": "P2",
                    "price": 20.0,
                    "created_at": "2026-12-18 10:00",
                },
                {
                    "product_id": "P3",
                    "price": 30,
                    "created_at": "2026.12.18 11:00",
                },
                {
                    "product_id": "P4",
                    "price": "¥699.00",
                    "created_at": "2026年12月18日 12:00",
                },
                {
                    "product_id": "P5",
                    "price": "待确认",
                    "created_at": "非法日期",
                },
            ],
        )
        types = {field["name"]: field["data_type"] for field in fields}
        self.assertEqual(types["product_id"], "string")
        self.assertEqual(types["price"], "number")
        self.assertEqual(types["created_at"], "datetime")


if __name__ == "__main__":
    unittest.main()
