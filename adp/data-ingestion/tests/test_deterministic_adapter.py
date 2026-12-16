from __future__ import annotations

import csv
import io
import json
import re
import unittest
from datetime import date, time
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
from openpyxl import Workbook

from app.report_graph.deterministic import (
    DeterministicParseResult,
    _consolidate_ocr_lines,
    _image_time_from_text,
    _merge_ocr_lines_by_row,
    build_deterministic_bundle,
    extract_image_records_from_ocr,
    parse_annotated_image,
)
from app.report_graph.adapter_rules import compile_adapter_rule
from app.report_graph.document import parse_report_file, segment_document
from app.report_graph.image_ocr import rapidocr_output_to_lines


def _zip_bytes(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def test_shooting_bulletin_zip_deduplicates_expands_and_preserves_versions() -> None:
    canonical = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height,Url,Phone\n"
        "实弹射击,R-18,海军司令部,"
        '"2026-12-01,2026-12-02",000000,090000,'
        '"[[119.1,22.9],[119.8,22.9],[119.8,22.5],[119.1,22.5],[119.1,22.9]]",'
        "25000呎,https://example.test/a,123\n"
    ).encode("utf-8-sig")
    revised = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Area,Central,Height\n"
        "实弹射击,R-18,海军司令部,2026-12-03,000000,090000,"
        '"[119.1,22.9],[119.8,22.9],[119.8,22.5],[119.1,22.5],[119.1,22.9]",'
        "[119.4,22.7],25000呎\n"
        "实弹射击,R-19,海军司令部,2026-11-31,000000,090000,,,25000呎\n"
    ).encode("utf-8-sig")
    archive = _zip_bytes(
        {
            "02_合并总表.csv": b"ignored",
            "03_文件清单.csv": b"ignored",
            "04_射击公告总表.xlsx": b"ignored",
            "root.csv": canonical,
            "01_按文件/root.csv": canonical,
            "01_按文件/revised.csv": revised,
        }
    )

    parsed = parse_report_file("shooting.zip", archive)

    assert parsed.metadata["adapter"] == "shooting_bulletin"
    assert parsed.metadata["source_file_count"] == 3
    assert parsed.metadata["unique_file_count"] == 2
    assert parsed.metadata["duplicate_file_count"] == 1
    assert parsed.metadata["event_count"] == 3
    assert any(item["code"] == "invalid_date" for item in parsed.warnings)
    records = parsed.deterministic_records
    assert [item.attributes["revision_sequence"] for item in records] == [1, 2, 3]
    assert records[0].attributes["geometry_type"] == "Polygon"
    assert records[0].attributes["bbox"] == [119.1, 22.5, 119.8, 22.9]
    assert records[0].attributes["source_row"] == 2

    chunks = segment_document(parsed)
    bundle = build_deterministic_bundle(chunks[0], records)

    assert len(bundle.events) == 3
    assert len(bundle.relations) == 6
    assert {item.surface for item in bundle.mentions} >= {
        "海军司令部",
        "实弹射击",
        "R-18限制区",
    }


def test_csv_layout_with_coordinate_system_column_is_normalized() -> None:
    content = (
        "Announce,Unit,Cause,Category,Date,Start,End,Coord,Area,Central,Height\n"
        "实弹射击,海军司令部,实弹射击,射击通报,2026-12-05,000000,090000,"
        'WGS84,"[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]",'
        "[119.25,22.75],25000呎\n"
    ).encode("utf-8-sig")

    parsed = parse_report_file("legacy.csv", content)
    record = parsed.deterministic_records[0]

    assert record.attributes["crs"] == "WGS84"
    assert record.attributes["geometry_type"] == "Polygon"
    assert record.attributes["bbox"] == [119.2, 22.7, 119.3, 22.8]


def test_gb18030_semicolon_csv_and_range_words_are_parsed() -> None:
    content = (
        "公告编号;日期;开始时间;结束时间;区域\n"
        'R-31;2026年12月1日至2026年12月2日;0900;1000;'
        '"[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]"\n'
    ).encode("gb18030")

    parsed = parse_report_file("legacy-semicolon.csv", content)

    assert parsed.metadata["event_count"] == 1
    record = parsed.deterministic_records[0]
    assert record.attributes["notice_number"] == "R-31"
    assert record.attributes["source_file"] == "legacy-semicolon.csv"


def test_repeated_temporal_warnings_are_aggregated_per_file() -> None:
    content = (
        "Date,Start,End\n2026-11-31,000000,090000\n2026-11-31,000000,090000\n"
    ).encode("utf-8-sig")

    parsed = parse_report_file("invalid-dates.csv", content)

    temporal = [
        warning for warning in parsed.warnings if warning["code"] == "invalid_date"
    ]
    assert len(temporal) == 1
    assert temporal[0]["count"] >= 2
    assert temporal[0]["file"] == "invalid-dates.csv"
    assert temporal[0]["examples"]


def test_excel_date_and_bounds_layout_is_normalized() -> None:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "射击公告"
    sheet.append(
        [
            "公告标题",
            "公告编号",
            "发布单位",
            "开始日期",
            "开始时间",
            "结束日期",
            "结束时间",
            "危险空域高度(英尺)",
            "经度最小",
            "经度最大",
            "纬度最小",
            "纬度最大",
            "来源文件",
        ]
    )
    sheet.append(
        [
            "海军射击公告",
            "R-18",
            "海军司令部",
            "2026-12-01",
            "08:00",
            "2026-12-01",
            "17:00",
            "25000",
            "120.091390",
            "120.274720",
            "22.648330",
            "22.715000",
            "notice.csv",
        ]
    )
    buffer = io.BytesIO()
    workbook.save(buffer)

    parsed = parse_report_file("notice.xlsx", buffer.getvalue())

    assert parsed.metadata["adapter"] == "shooting_bulletin"
    assert parsed.metadata["event_count"] == 1
    record = parsed.deterministic_records[0]
    assert record.attributes["notice_number"] == "R-18"
    assert record.attributes["source_file"].endswith("notice.xlsx#射击公告.csv")
    assert record.attributes["geometry_type"] == "Polygon"
    assert record.attributes["bbox"] == [120.09139, 22.64833, 120.27472, 22.715]


def test_excel_typed_time_and_forward_filled_merged_values_are_preserved() -> None:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "射击公告"
    sheet.append(["海军射击公告"])
    sheet.append(["公告编号", "日期", "开始时间", "结束时间", "区域"])
    sheet.append(
        [
            "R-40",
            date(2026, 12, 1),
            time(9, 0),
            time(10, 30),
            "[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]",
        ]
    )
    sheet.append(
        [
            None,
            None,
            time(13, 0),
            time(14, 0),
            "[119.4,22.8],[119.5,22.8],[119.5,22.7],[119.4,22.7]",
        ]
    )
    buffer = io.BytesIO()
    workbook.save(buffer)

    parsed = parse_report_file("typed-times.xlsx", buffer.getvalue())

    assert parsed.metadata["event_count"] == 2
    records = parsed.deterministic_records
    assert all(item.attributes["notice_number"] == "R-40" for item in records)
    assert records[0].attributes["time_precision"] == "minute"
    assert records[0].time_expression.startswith("2026-12-01T09:00:00")
    assert records[1].time_expression.startswith("2026-12-01T13:00:00")


def test_excel_reference_sheet_is_skipped_without_temporal_warning() -> None:
    workbook = Workbook()
    data_sheet = workbook.active
    data_sheet.title = "射击公告"
    data_sheet.append(["公告编号", "日期", "开始时间", "结束时间"])
    data_sheet.append(["R-51", "2026-12-01", "08:00", "09:00"])

    reference_sheet = workbook.create_sheet("说明")
    reference_sheet.append(["资料来源", "https://example.test"])
    reference_sheet.append(["备注", "数据由官网按月汇总"])
    reference_sheet.append(
        ["开始/结束日期时间", "由原始字段解析；无法解析者留空"]
    )

    buffer = io.BytesIO()
    workbook.save(buffer)

    parsed = parse_report_file("mixed-sheets.xlsx", buffer.getvalue())

    assert parsed.metadata["event_count"] == 1
    diagnostics = {
        item["file"]: item for item in parsed.metadata["input_diagnostics"]
    }
    reference = diagnostics["mixed-sheets.xlsx#说明"]
    assert reference["sheet_type"] == "reference"
    assert reference["skip_reason"] == "no_supported_temporal_table"
    assert not any(
        item["code"] == "invalid_date"
        and item.get("file", "").endswith("#说明.csv")
        for item in parsed.warnings
    )


def test_invalid_temporal_interval_keeps_start_and_rejects_fabricated_end() -> None:
    content = (
        "Date,Start,End\n"
        "2026-12-08,230000,090000\n"
    ).encode("utf-8-sig")

    parsed = parse_report_file("reversed-time.csv", content)

    record = parsed.deterministic_records[0]
    assert record.time_expression.startswith("2026-12-08T23:00:00")
    assert "~" not in record.time_expression
    assert record.attributes["time_precision"] == "day"
    assert "non_positive_duration" in record.attributes["time_assumptions"]


def test_homogeneous_image_zip_is_parsed_as_one_report() -> None:
    archive = _zip_bytes(
        {
            "frames/port-01.png": b"image-one",
            "frames/port-02.png": b"image-two",
        }
    )

    def fake_parse(filename: str, content: bytes) -> DeterministicParseResult:
        assert content in {b"image-one", b"image-two"}
        return DeterministicParseResult(
            records=[],
            text="",
            blocks=[],
            metadata={"source_file": filename},
            warnings=[],
            media_type="image/png",
        )

    with patch(
        "app.report_graph.deterministic.parse_annotated_image",
        side_effect=fake_parse,
    ):
        parsed = parse_report_file("annotated-images.zip", archive)

    assert parsed.metadata["adapter"] == "image_annotation_zip"
    assert parsed.metadata["source_file_count"] == 2
    assert parsed.metadata["image_files"] == [
        "frames/port-01.png",
        "frames/port-02.png",
    ]


def test_homogeneous_document_zip_is_merged_in_archive_order() -> None:
    archive = _zip_bytes(
        {
            "reports/report-a.txt": "第一份报文：测试舰甲驶往甲海域。".encode("utf-8"),
            "reports/report-b.md": "第二份报文：测试舰乙驻泊乙码头。".encode("utf-8"),
        }
    )

    parsed = parse_report_file("reports.zip", archive)

    assert parsed.metadata["adapter"] == "document_archive"
    assert parsed.metadata["source_file_count"] == 2
    assert parsed.metadata["document_files"] == [
        "reports/report-a.txt",
        "reports/report-b.md",
    ]
    assert "第一份报文" in parsed.text
    assert "第二份报文" in parsed.text
    assert [block.page for block in parsed.blocks] == [1, 2]
    assert parsed.page_count == 2


def test_mixed_type_zip_is_rejected_before_parsing() -> None:
    archive = _zip_bytes(
        {
            "notice.csv": b"Date,Start,End\n2026-12-01,000000,090000\n",
            "annotated.png": b"not-an-image",
        }
    )

    with pytest.raises(ValueError, match="混合类型 ZIP"):
        parse_report_file("mixed.zip", archive)


def test_zip_path_traversal_is_rejected() -> None:
    archive = _zip_bytes({"../escape.csv": b"Date,Start,End\n"})

    with pytest.raises(ValueError, match="路径穿越"):
        parse_report_file("unsafe.zip", archive)


def test_image_ocr_records_associate_hulls_with_boxes_and_activity() -> None:
    result = extract_image_records_from_ocr(
        filename="port.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "2026-06-01 10:00",
                "x": 100,
                "y": 20,
                "width": 180,
                "height": 20,
            },
            {
                "text": "F-1101",
                "x": 310,
                "y": 210,
                "width": 60,
                "height": 18,
            },
            {
                "text": "远潮级导弹巡防舰 靠泊补给",
                "x": 330,
                "y": 235,
                "width": 180,
                "height": 20,
            },
            {
                "text": "P-607",
                "x": 720,
                "y": 420,
                "width": 56,
                "height": 18,
            },
            {
                "text": "海哨级巡逻舰 出港警戒",
                "x": 740,
                "y": 445,
                "width": 165,
                "height": 20,
            },
            {
                "text": "北湾内泊位 3 艘",
                "x": 340,
                "y": 280,
                "width": 120,
                "height": 20,
            },
        ],
        rectangles=[
            [280, 190, 95, 22],
            [690, 400, 92, 20],
        ],
    )

    assert len(result.records) == 2
    assert result.records[0].attributes["ship_class"] == "巡防舰"
    assert result.records[0].attributes["activity"] == "靠泊补给"
    assert result.records[0].attributes["bbox_px"] == [280.0, 190.0, 95.0, 22.0]
    assert result.records[1].attributes["activity"] == "出港警戒"
    assert all(item.startswith("2026-06-01") for item in (result.records[0].sentence,))


def test_image_ocr_merges_fragmented_hull_label_on_same_row() -> None:
    lines = [
        {
            "text": "A-310",
            "x": 100,
            "y": 120,
            "width": 42,
            "height": 14,
        },
        {
            "text": "1",
            "x": 148,
            "y": 121,
            "width": 8,
            "height": 14,
        },
        {
            "text": "位于码头",
            "x": 100,
            "y": 180,
            "width": 60,
            "height": 14,
        },
    ]

    merged = _merge_ocr_lines_by_row(lines)

    assert len(merged) == 1
    assert merged[0]["text"] == "A-3101"
    assert merged[0]["x"] == 124


def test_image_ocr_rejects_truncated_hulls_and_reuses_no_box() -> None:
    result = extract_image_records_from_ocr(
        filename="dense-labels.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "F-1101",
                "x": 310,
                "y": 210,
                "width": 60,
                "height": 18,
            },
            {
                "text": "P-607",
                "x": 312,
                "y": 212,
                "width": 56,
                "height": 18,
            },
            {
                "text": "F-120",
                "x": 410,
                "y": 260,
                "width": 52,
                "height": 18,
            },
        ],
        rectangles=[[280, 190, 95, 22]],
    )

    assert result.records == []
    assert result.metadata["unrecognized_target_count"] == 1
    assert result.metadata["unrecognized_targets"][0]["bbox_px"] == [
        280.0,
        190.0,
        95.0,
        22.0,
    ]
    candidate_hulls = {
        item["hull"]
        for item in result.metadata["unrecognized_targets"][0]["candidates"]
    }
    assert {"F-1101", "P-607"}.issubset(candidate_hulls)
    assert (
        result.metadata["unrecognized_targets"][0]["candidate_margin"]
        is not None
    )
    assert "image_targets_unresolved" in {
        warning["code"] for warning in result.warnings
    }


def test_unresolved_geometry_noise_does_not_warn_when_ships_were_extracted() -> None:
    result = extract_image_records_from_ocr(
        filename="port.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "A-3101",
                "x": 105,
                "y": 90,
                "width": 60,
                "height": 18,
                "score": 0.9,
                "source": "rapidocr",
            }
        ],
        rectangles=[
            [80, 80, 50, 20],
            [500, 500, 100, 15],
        ],
    )

    assert len(result.records) == 1
    assert result.metadata["unrecognized_target_count"] == 1
    assert result.metadata["ambiguous_unresolved_target_count"] == 0
    assert "image_targets_unresolved" not in {
        warning["code"] for warning in result.warnings
    }


def test_image_distant_label_is_not_assigned_to_unrelated_box() -> None:
    result = extract_image_records_from_ocr(
        filename="far-label.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "A-3101",
                "x": 40,
                "y": 40,
                "width": 60,
                "height": 18,
                "score": 0.99,
            }
        ],
        rectangles=[[900, 700, 100, 30]],
    )

    assert result.records == []
    assert "image_annotations_not_found" in {
        warning["code"] for warning in result.warnings
    }


def test_image_review_ignores_boxes_that_only_contain_ui_text() -> None:
    result = extract_image_records_from_ocr(
        filename="port-panel.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "A-3101",
                "x": 105,
                "y": 90,
                "width": 60,
                "height": 18,
                "score": 0.99,
            },
            {
                "text": "港口概况",
                "x": 550,
                "y": 509,
                "width": 70,
                "height": 18,
                "score": 0.98,
            },
        ],
        rectangles=[
            [80, 80, 50, 20],
            [500, 500, 100, 18],
        ],
        review_rectangle_indexes=[0, 1],
    )

    assert len(result.records) == 1
    assert result.metadata["unrecognized_target_count"] == 0
    assert result.metadata["text_only_rectangle_count"] == 1


def test_image_ignores_hull_like_fragment_inside_long_noisy_ocr_row() -> None:
    result = extract_image_records_from_ocr(
        filename="ocr-noise.png",
        width=1400,
        height=1000,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "港勤级辅助船 " + "乱码" * 30 + " I-111",
                "x": 706,
                "y": 677,
                "width": 900,
                "height": 40,
                "score": 0.99,
                "source": "tesseract",
            },
            {
                "text": "ame2025-12-012025-12-01 03:07",
                "x": 706,
                "y": 677,
                "width": 180,
                "height": 20,
                "score": 0.99,
                "source": "ocr_row_merge",
            },
        ],
        rectangles=[[697, 653, 18, 47]],
    )

    assert result.records == []
    assert result.metadata["hull_candidate_count"] == 0


def test_image_spatial_dedup_keeps_best_canonical_hull_reading() -> None:
    result = extract_image_records_from_ocr(
        filename="ocr-alternatives.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "AA-31044",
                "x": 105,
                "y": 90,
                "width": 70,
                "height": 18,
                "score": 0.9999,
                "source": "tesseract_refined",
            },
            {
                "text": "A-3101",
                "x": 105,
                "y": 90,
                "width": 60,
                "height": 18,
                "score": 0.9998,
                "source": "rapidocr_tile",
            },
            {
                "text": "S-531",
                "x": 105,
                "y": 90,
                "width": 55,
                "height": 18,
                "score": 0.9997,
                "source": "tesseract_refined",
            },
        ],
        rectangles=[[80, 80, 50, 20]],
    )

    assert [item.mentions[0].surface for item in result.records] == ["A-3101"]
    assert result.metadata["hull_candidate_count"] == 1


def test_ocr_row_merge_does_not_join_distant_ui_fragments() -> None:
    merged = _merge_ocr_lines_by_row(
        [
            {
                "text": "A-3101",
                "x": 130,
                "y": 30,
                "width": 60,
                "height": 18,
            },
            {
                "text": "靠泊补给",
                "x": 420,
                "y": 30,
                "width": 80,
                "height": 18,
            },
        ]
    )

    assert merged == []


def test_rapidocr_polygon_is_normalized_to_common_line_shape() -> None:
    lines = rapidocr_output_to_lines(
        boxes=[
            [[10, 20], [110, 20], [110, 42], [10, 42]],
            [[0, 0], [5, 0], [5, 5], [0, 5]],
        ],
        texts=["F-1202", "低置信"],
        scores=[0.93, 0.2],
        text_score=0.5,
    )

    assert lines == [
        {
            "text": "F-1202",
            "x": 60.0,
            "y": 31.0,
            "width": 100.0,
            "height": 22.0,
            "score": 0.93,
            "source": "rapidocr",
        }
    ]


def test_image_time_missing_stays_empty_and_does_not_use_current_time() -> None:
    result = extract_image_records_from_ocr(
        filename="port_capture.png",
        width=1200,
        height=800,
        observed_at="",
        ocr_lines=[
            {
                "text": "A-3101",
                "x": 310,
                "y": 210,
                "width": 60,
                "height": 18,
                "score": 0.9,
                "source": "rapidocr",
            }
        ],
        rectangles=[[280, 190, 95, 22]],
    )

    assert len(result.records) == 1
    assert result.records[0].time_expression == ""
    assert result.records[0].sentence.startswith("A-3101 ")
    assert result.records[0].attributes["time_assumptions"] == [
        "observed_at_missing"
    ]
    assert result.metadata["observed_at"] == ""


def test_image_time_helpers_support_space_and_compact_filename_forms() -> None:
    assert _image_time_from_text("port_20261214_0302.png") == (
        "2026-12-14T03:02:00+08:00",
        "minute",
    )
    assert _image_time_from_text("2026年12月14日") == (
        "2026-12-14T00:00:00+08:00",
        "day",
    )
    assert _image_time_from_text("2026-12-14 03:02:11") == (
        "2026-12-14T03:02:11+08:00",
        "second",
    )


def test_image_generic_hull_prefix_and_separator_are_supported() -> None:
    result = extract_image_records_from_ocr(
        filename="port.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "DDG 1234",
                "x": 310,
                "y": 210,
                "width": 72,
                "height": 18,
                "score": 0.88,
                "source": "rapidocr",
            }
        ],
        rectangles=[[280, 190, 95, 22]],
    )

    assert len(result.records) == 1
    assert result.records[0].mentions[0].surface == "DDG-1234"
    assert result.records[0].relations == ()
    assert result.records[0].location_key is None


def test_image_port_name_links_hull_to_port_location() -> None:
    result = extract_image_records_from_ocr(
        filename="port.png",
        width=1200,
        height=800,
        observed_at="2026-06-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "左营港 态势标注",
                "x": 600,
                "y": 30,
                "width": 220,
                "height": 24,
                "score": 0.96,
                "source": "rapidocr",
            },
            {
                "text": "A-3101",
                "x": 310,
                "y": 610,
                "width": 72,
                "height": 18,
                "score": 0.9,
                "source": "rapidocr",
            },
        ],
        rectangles=[[280, 590, 95, 40]],
    )

    assert len(result.records) == 1
    record = result.records[0]
    assert "位于左营港" in record.sentence
    assert record.mentions[1].surface == "左营港"
    assert record.mentions[1].entity_type == "Location"
    assert len(record.relations) == 1


def test_all_known_shooting_bulletin_header_variants_are_recognized() -> None:
    variants = [
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "Start",
            "End",
            "Cause",
            "Category",
            "Central",
            "Coords",
            "Height",
            "Url",
            "Phone",
        ],
        [
            "通报单位",
            "单位",
            "碍航原因",
            "碍航类别",
            "开始时间",
            "结束时间",
            "座标系统",
            "限制区域",
            "区域中心",
            "限制高度",
            "公告网址",
        ],
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "Start",
            "End",
            "Coords",
            "Height",
            "Url",
            "Phone",
        ],
        [
            "Announce",
            "Unit",
            "Cause",
            "Category",
            "Date",
            "Start",
            "End",
            "Coord",
            "Area",
            "Central",
            "Height",
            "Phone",
        ],
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "StartDate",
            "EndDate",
            "Coords",
            "Height",
            "URL",
            "Phone",
        ],
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "Start",
            "End",
            "Coords",
            "Height",
            "URL",
            "Phone",
        ],
        [
            "Announce",
            "Unit",
            "Cause",
            "Category",
            "Date",
            "Start",
            "End",
            "Coord",
            "Area",
            "Central",
            "Height",
            "Phone",
            "Email",
        ],
        [
            "Announce",
            "Unit",
            "Cause",
            "Category",
            "Date",
            "Start",
            "End",
            "Coord",
            "Area",
            "Central",
            "Height",
            "Phone",
            "E-mail",
        ],
        [
            "Announce",
            "Unit",
            "Cause",
            "Category",
            "Date",
            "Start",
            "End",
            "Coords",
            "Area",
            "Central",
            "Height",
            "Phone",
        ],
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "Start",
            "Coords",
            "Height",
            "Url",
            "Phone",
        ],
    ]
    values = {
        "Announce": "实弹射击",
        "AnnounceNo": "R-18",
        "Unit": "海军司令部",
        "Date": "2026-12-05",
        "Start": "000000",
        "End": "090000",
        "StartDate": "2026-12-05",
        "EndDate": "2026-12-05",
        "Cause": "实弹射击",
        "Category": "射击通报",
        "Central": "[119.25,22.75]",
        "Coord": "WGS84",
        "Coords": "[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",
        "Area": "[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",
        "Height": "25000呎",
        "Phone": "123",
        "Email": "mail@example.test",
        "E-mail": "mail@example.test",
        "Url": "https://example.test",
        "URL": "https://example.test",
        "公告网址": "https://example.test",
        "通报单位": "实弹射击",
        "单位": "海军司令部",
        "碍航原因": "实弹射击",
        "碍航类别": "射击通报",
        "开始时间": "2026-12-05T00:00:00+08:00",
        "结束时间": "2026-12-05T09:00:00+08:00",
        "座标系统": "WGS84",
        "限制区域": "[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",
        "区域中心": "[119.25,22.75]",
        "限制高度": "25000呎",
    }
    parsed_events = []
    for headers in variants:
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(headers)
        writer.writerow([values.get(header, "") for header in headers])
        parsed = parse_report_file(
            "variant.csv",
            buffer.getvalue().encode("utf-8-sig"),
        )
        parsed_events.append(len(parsed.deterministic_records))

    assert parsed_events == [1] * len(variants)


def test_shooting_bulletin_workbook_is_normalized() -> None:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "射击公告"
    sheet.append(
        [
            "Announce",
            "AnnounceNo",
            "Unit",
            "Date",
            "Start",
            "End",
            "Coords",
            "Height",
        ]
    )
    sheet.append(
        [
            "实弹射击",
            "R-18",
            "海军司令部",
            "2026-12-06",
            "000000",
            "090000",
            "[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",
            "25000呎",
        ]
    )
    buffer = io.BytesIO()
    workbook.save(buffer)

    parsed = parse_report_file("notice.xlsx", buffer.getvalue())

    assert parsed.metadata["adapter"] == "shooting_bulletin"
    assert len(parsed.deterministic_records) == 1
    assert parsed.deterministic_records[0].attributes["bbox"] == [
        119.2,
        22.7,
        119.3,
        22.8,
    ]


def _test_png_bytes() -> bytes:
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (1432, 1246), "white").save(buffer, format="PNG")
    return buffer.getvalue()


def test_annotated_image_adaptive_ocr_skips_full_sweep_when_hulls_complete() -> None:
    lines = [
        {
            "text": hull,
            "x": 280 + index * 90,
            "y": 220,
            "width": 52,
            "height": 18,
            "score": 0.99,
            "source": "rapidocr",
        }
        for index, hull in enumerate(("A-3101", "L-2001", "P-4101"))
    ]
    with (
        patch(
            "app.report_graph.deterministic.rapidocr_lines",
            return_value=lines,
        ),
        patch(
            "pytesseract.image_to_data",
            side_effect=AssertionError("Tesseract full sweep should not run"),
        ),
        patch(
            "pytesseract.image_to_string",
            side_effect=AssertionError("Tesseract full sweep should not run"),
        ),
    ):
        parsed = parse_annotated_image("annotated.png", _test_png_bytes())

    assert parsed.metadata["ocr_fallback_used"] is False
    assert parsed.metadata["ocr_view_count"] == 6
    assert parsed.metadata["ocr_primary_hull_count"] == 3


def test_annotated_image_runs_fallback_when_only_one_hull_is_seen() -> None:
    lines = [
        {
            "text": "L-2001",
            "x": 320,
            "y": 220,
            "width": 52,
            "height": 18,
            "score": 0.99,
            "source": "rapidocr",
        }
    ]
    with (
        patch(
            "app.report_graph.deterministic.rapidocr_lines",
            return_value=lines,
        ),
        patch("pytesseract.image_to_data", return_value={"text": []}) as image_to_data,
        patch("pytesseract.image_to_string", return_value=""),
    ):
        parsed = parse_annotated_image("hard.png", _test_png_bytes())

    assert parsed.metadata["ocr_fallback_used"] is True
    assert parsed.metadata["ocr_view_count"] == 19
    assert image_to_data.called


def test_annotated_image_no_data_text_skips_full_fallback() -> None:
    lines = [
        {
            "text": text,
            "x": 300,
            "y": 100 + index * 30,
            "width": 180,
            "height": 20,
            "score": 0.99,
            "source": "rapidocr",
        }
        for index, text in enumerate(
            (
                "2025-12-03 03:03",
                "左营港 原始影像",
                "无数据",
                "云层遮挡或有效影像不足",
            )
        )
    ]
    with (
        patch(
            "app.report_graph.deterministic.rapidocr_lines",
            return_value=lines,
        ),
        patch(
            "pytesseract.image_to_data",
            side_effect=AssertionError("No-data frame should stay on primary OCR"),
        ),
        patch(
            "pytesseract.image_to_string",
            side_effect=AssertionError("No-data frame should stay on primary OCR"),
        ),
    ):
        parsed = parse_annotated_image("no-data.png", _test_png_bytes())

    assert parsed.metadata["ocr_fallback_used"] is False
    assert parsed.metadata["ocr_view_count"] == 6
    assert not parsed.records


def test_image_ocr_row_merge_does_not_join_sprawling_sidebar_rows() -> None:
    lines = [
        {
            "text": f"片段{index}",
            "x": 18 + index * 54,
            "y": 120,
            "width": 36,
            "height": 14,
        }
        for index in range(6)
    ]
    merged = _merge_ocr_lines_by_row(lines)
    assert merged
    assert all(item["width"] <= 240 for item in merged)


class DeterministicAdapterUnittest(unittest.TestCase):
    def test_shooting_bulletin_zip_deduplicates_expands_and_preserves_versions(
        self,
    ) -> None:
        test_shooting_bulletin_zip_deduplicates_expands_and_preserves_versions()

    def test_csv_layout_with_coordinate_system_column_is_normalized(self) -> None:
        test_csv_layout_with_coordinate_system_column_is_normalized()

    def test_image_ocr_records_associate_hulls_with_boxes_and_activity(self) -> None:
        test_image_ocr_records_associate_hulls_with_boxes_and_activity()

    def test_all_known_shooting_bulletin_header_variants_are_recognized(self) -> None:
        test_all_known_shooting_bulletin_header_variants_are_recognized()

    def test_shooting_bulletin_workbook_is_normalized(self) -> None:
        test_shooting_bulletin_workbook_is_normalized()


def test_shooting_bulletin_same_region_many_windows_creates_one_location() -> None:
    rows = [
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height",
        *[
            f'实弹射击,R-18,海军司令部,2026-12-{day:02d},000000,060000,'
            f'"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",25000呎'
            for day in range(1, 26)
        ],
    ]
    parsed = parse_report_file("many-windows.csv", "\n".join(rows).encode("utf-8"))
    records = parsed.deterministic_records
    assert len(records) == 25
    assert len({item.attributes["location_identity"] for item in records}) == 1
    chunks = segment_document(parsed)
    bundle = build_deterministic_bundle(chunks[0], records)
    location_surfaces = {
        item.surface
        for item in bundle.mentions
        if item.candidate_type == "Location"
    }
    assert location_surfaces == {"R-18限制区"}


def test_shooting_bulletin_geometry_order_and_jitter_keep_same_location() -> None:
    content = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height\n"
        '实弹射击,R-18,海军司令部,2026-12-01,000000,060000,'
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",25000呎\n'
        '实弹射击,R-19,海军司令部,2026-12-02,000000,060000,'
        '"[[119.20001,22.70001],[119.3,22.7],[119.30001,22.8],[119.2,22.8]]",25000呎\n'
    ).encode("utf-8")
    parsed = parse_report_file("jitter.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 2
    assert len({item.attributes["location_identity"] for item in records}) == 1
    assert len({item.mentions[-1].surface for item in records}) == 1


def test_shooting_bulletin_coordinate_only_region_uses_source_filename_label() -> None:
    content = (
        "Announce,Unit,Date,Start,End,Coords,Height\n"
        '实弹射击,海军司令部,2026-12-01,000000,060000,'
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.8]]",25000呎\n'
        '实弹射击,海军司令部,2026-12-02,000000,060000,'
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.80026]]",25000呎\n'
    ).encode("utf-8")
    parsed = parse_report_file(
        "9597931290994dd4-2020-11-26_20896_海军109年12月份R-27靶区公告.csv",
        content,
    )
    records = parsed.deterministic_records
    assert len(records) == 2
    assert len({item.attributes["location_identity"] for item in records}) == 1
    chunks = segment_document(parsed)
    bundle = build_deterministic_bundle(chunks[0], records)
    surfaces = {
        item.surface
        for item in bundle.mentions
        if item.candidate_type == "Location"
    }
    assert surfaces == {"R-27靶区"}
    assert not any(item.get("code") == "area_name_missing" for item in parsed.warnings)


def test_shooting_bulletin_unnamed_coordinates_use_traceable_coordinate_label() -> None:
    content = (
        "Announce,Unit,Date,Start,End,Coords,Height\n"
        '实弹射击,海军司令部,2026-12-01,000000,060000,'
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",25000呎\n'
    ).encode("utf-8")
    parsed = parse_report_file("unlabelled-bulletin.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 1
    chunks = segment_document(parsed)
    bundle = build_deterministic_bundle(chunks[0], records)
    surfaces = {
        item.surface
        for item in bundle.mentions
        if item.candidate_type == "Location"
    }
    assert len(surfaces) == 1
    surface = next(iter(surfaces))
    assert surface.startswith("未命名限制区(")
    assert not re.fullmatch(r"区域-[0-9a-f]+限制区", surface)
    assert any(item.get("code") == "area_name_missing" for item in parsed.warnings)


def test_shooting_bulletin_point_and_polygon_same_center_merge() -> None:
    content = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Central,Height\n"
        '实弹射击,R-18,海军司令部,2026-12-01,000000,060000,'
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",[119.25,22.75],25000呎\n'
        '实弹射击,R-19,海军司令部,2026-12-02,000000,060000,,'
        '[119.25,22.75],25000呎\n'
    ).encode("utf-8")
    parsed = parse_report_file("point-polygon.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 2
    assert len({item.attributes["location_identity"] for item in records}) == 1
    assert len({item.mentions[-1].surface for item in records}) == 1


def test_shooting_bulletin_missing_area_does_not_create_synthetic_location() -> None:
    content = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Area,Central,Height\n"
        "实弹射击,R-18,海军司令部,2026-12-01,000000,060000,,,,25000呎\n"
    ).encode("utf-8")
    parsed = parse_report_file("no-area.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 1
    assert records[0].location_key is None
    assert not any(item.entity_type == "Location" for item in records[0].mentions)
    assert any(item["code"] == "area_unresolved" for item in parsed.warnings)


def test_shooting_bulletin_same_name_far_apart_stays_distinct() -> None:
    content = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Area,Central,Height\n"
        "实弹射击,R-18,海军司令部,2026-12-01,000000,060000,东部限制区,[119.2,22.8],25000呎\n"
        "实弹射击,R-19,海军司令部,2026-12-02,000000,060000,东部限制区,[121.2,24.8],25000呎\n"
    ).encode("utf-8")
    parsed = parse_report_file("far-apart.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 2
    assert len({item.attributes["location_identity"] for item in records}) == 2
    assert len({item.mentions[-1].surface for item in records}) == 2


def test_ocr_consolidation_uses_normalized_text_and_spatial_distance() -> None:
    lines = [
        {"text": "S-1234", "x": 10.0, "y": 10.0, "score": 0.95},
        {"text": "s-1234", "x": 18.0, "y": 15.0, "score": 0.72},
        {"text": "S-1234", "x": 120.0, "y": 120.0, "score": 0.9},
    ]
    consolidated = _consolidate_ocr_lines(
        lines,
        duplicate_distance_px=18,
    )
    assert sorted(item["text"] for item in consolidated) == ["S-1234", "S-1234"]
    assert len([item for item in consolidated if item["x"] > 100]) == 1


def test_shooting_bulletin_medium_geometry_match_enters_review() -> None:
    content = (
        "Announce,AnnounceNo,Unit,Date,Start,End,Coords,Height\n"
        "实弹射击,R-18,海军司令部,2026-12-01,000000,060000,"
        '"[[119.2,22.8],[119.3,22.8],[119.3,22.7],[119.2,22.7]]",25000呎\n'
        "实弹射击,R-19,海军司令部,2026-12-02,000000,060000,"
        '"[[119.2008,22.8],[119.3008,22.8],[119.3008,22.7],[119.2008,22.7]]",25000呎\n'
    ).encode("utf-8")
    parsed = parse_report_file("medium-review.csv", content)
    records = parsed.deterministic_records
    assert len(records) == 2
    assert len({item.attributes["location_identity"] for item in records}) == 2
    assert any(item["code"] == "location_merge_review" for item in parsed.warnings)


def test_annotated_image_adapter_rule_applies_custom_hull_class_and_activity() -> None:
    rule = compile_adapter_rule(
        json.dumps(
            {
                "schema_version": "1",
                "kind": "adapter_rule",
                "name": "自定义图片规则",
                "adapter": "annotated_image",
                "application_mode": "extend",
                "hull_patterns": [r"(?<![A-Z0-9])X-\d{4}(?![A-Z0-9])"],
                "ship_classes": {"试验": "试验舰"},
                "activities": ["测试活动"],
                "locations": ["试验泊位"],
                "thresholds": {"rectangle_match_min_score": 0.34},
            },
            ensure_ascii=False,
        )
    )
    result = extract_image_records_from_ocr(
        filename="custom-image.png",
        width=1200,
        height=800,
        observed_at="2026-12-01T10:00:00+08:00",
        ocr_lines=[
            {
                "text": "X-4321",
                "x": 310,
                "y": 210,
                "width": 60,
                "height": 18,
                "score": 0.96,
                "source": "rapidocr",
            },
            {
                "text": "试验舰 测试活动 试验泊位",
                "x": 340,
                "y": 235,
                "width": 180,
                "height": 20,
                "score": 0.94,
                "source": "rapidocr",
            },
        ],
        rectangles=[[280, 190, 95, 22]],
        adapter_rule=rule,
    )
    assert len(result.records) == 1
    record = result.records[0]
    assert record.attributes["ship_class"] == "试验舰"
    assert record.attributes["activity"] == "测试活动"
    assert any(
        mention.entity_type == "Equipment" and mention.surface == "X-4321"
        for mention in record.mentions
    )
    assert any(
        mention.entity_type == "Location" and mention.surface == "试验泊位"
        for mention in record.mentions
    )
