from __future__ import annotations

import csv
import io
import unittest
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
from openpyxl import Workbook

from app.report_graph.deterministic import (
    DeterministicParseResult,
    _merge_ocr_lines_by_row,
    build_deterministic_bundle,
    extract_image_records_from_ocr,
)
from app.report_graph.document import parse_report_file, segment_document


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

    assert len(result.records) == 1
    assert result.records[0].mentions[0].surface == "F-1101"
    assert all(record.mentions[0].surface != "F-120" for record in result.records)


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
