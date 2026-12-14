# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import shutil
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

from pypdf import PdfWriter

from app.pdf_ocr import PdfOcrResult
from app.document_extraction import (
    MAX_TABLE_PREVIEW_ROWS,
    MAX_TABLE_PREVIEWS,
    _table_metadata,
)
from app.report_graph.document import (
    ReportChunkData,
    _table_is_redundant,
    normalize_ocr_text,
    parse_report_file,
    report_parser_cache_key,
)
from app.report_graph.extractor import (
    ExtractionBundle,
    ExtractionEvidence,
    ExtractionMention,
    ExtractionRelation,
    RuleBasedExtractor,
    combine_model_and_rules,
)
from app.report_graph.lexicon import DEFAULT_TERMS
from app.report_graph.temporal import parse_temporal_expression
from app.report_graph.validation import validate_bundle

ANCHOR = datetime(
    2026,
    12,
    5,
    8,
    30,
    tzinfo=ZoneInfo("Asia/Shanghai"),
)

TAIWAN_01 = """报文编号：TWN-AUD-01
发布时间：2026-12-01 08:30
发布单位：台湾海军
接收单位：高雄港务中心

2026年12月1日，台湾海军“成功舰”从高雄港出发，向西南海域航行。
同期，台湾海巡署“安平舰”在澎湖海域执行例行巡防任务。
高雄港位于台湾西南部，是本次公开航情记录的出发点。

事件：成功舰航行事件
时间：2026-12-01
地点：高雄港至西南海域
参与方：台湾海军、成功舰
原文依据：2026年12月1日，台湾海军“成功舰”从高雄港出发，向西南海域航行。"""

TAIWAN_02 = """2026年12月2日下午，台湾海巡署“安平舰”从马公港出发，前往澎湖海域执行联合搜救演练。
原文依据：2026年12月2日下午，台湾海巡署“安平舰”从马公港出发，前往澎湖海域执行联合搜救演练。"""

TAIWAN_03 = """台湾海军“基隆舰”从苏澳港出发，在台湾东北部海域参加公开训练活动。
原文依据：台湾海军“基隆舰”从苏澳港出发，参加台湾东北部海域公开训练活动。"""

TAIWAN_04 = """On 4 December 2026, Taiwan Navy vessel Cheng Kung departed Hualien Port and moved east toward the open sea for a routine public training activity.
Event: Cheng Kung training movement
Location: Hualien Port and eastern waters"""

TAIWAN_05 = """报文编号：TWN-AUD-05
发布单位：台湾海军
接收单位：苏澳港务协调中心
2026年12月5日上午，台湾海军基隆舰从苏澳港出发，
在台湾东北部海域参加公开训练活动。
参与方：台湾海军、基隆舰、苏澳港务协调中心"""


class ReportGraphExtractionCoverageTest(unittest.TestCase):
    def test_markdown_headings_lists_and_tables_keep_block_boundaries(self) -> None:
        parsed = parse_report_file(
            "notice.md",
            (
                "# 航情通报\n\n"
                "- 第一项\n"
                "- 第二项\n\n"
                "|舰号|状态|\n"
                "|---|---|\n"
                "|A-3101|靠泊|\n"
            ).encode(),
        )

        kinds = [block.kind for block in parsed.blocks]
        self.assertIn("heading", kinds)
        self.assertIn("list", kinds)
        self.assertIn("table", kinds)
        self.assertEqual(parsed.metadata["heading_count"], 1)
        self.assertEqual(parsed.metadata["list_item_count"], 2)
        self.assertEqual(parsed.metadata["table_block_count"], 1)

    def test_docx_reads_header_footer_and_nested_textbox(self) -> None:
        from docx import Document
        from docx.oxml import parse_xml
        from docx.oxml.ns import nsdecls

        document = Document()
        document.sections[0].header.paragraphs[0].text = "页眉：机密"
        document.sections[0].footer.paragraphs[0].text = "页脚：第 1 页"
        document.add_paragraph("正文：A-3101 靠泊。")
        paragraph = document.add_paragraph()
        paragraph._p.append(
            parse_xml(
                f'<w:r {nsdecls("w")}>'
                "<w:txbxContent><w:p><w:r><w:t>文本框：B-2201</w:t>"
                "</w:r></w:p></w:txbxContent></w:r>"
            )
        )
        buffer = io.BytesIO()
        document.save(buffer)

        parsed = parse_report_file("notice.docx", buffer.getvalue())

        self.assertIn("页眉：机密", parsed.text)
        self.assertIn("页脚：第 1 页", parsed.text)
        self.assertIn("文本框：B-2201", parsed.text)
        self.assertGreaterEqual(parsed.metadata["source_regions"]["header"], 1)
        self.assertGreaterEqual(parsed.metadata["source_regions"]["footer"], 1)
        self.assertGreaterEqual(parsed.metadata["source_regions"]["body"], 2)

    def test_pdf_with_short_native_text_still_requests_ocr(self) -> None:
        reader = SimpleNamespace(
            is_encrypted=False,
            pages=[SimpleNamespace(extract_text=lambda: "短标题")],
        )
        with (
            patch("pypdf.PdfReader", return_value=reader),
            patch(
                "app.report_graph.document._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.report_graph.document.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={1: "扫描正文：A-3101 靠泊"},
                    metadata={
                        "engine": "rapidocr",
                        "engines": ["rapidocr"],
                        "recognized_pages": [1],
                        "processed_pages": [1],
                    },
                ),
            ) as ocr,
        ):
            parsed = parse_report_file("mixed-text.pdf", b"%PDF")

        self.assertEqual(ocr.call_args.args[1], [1])
        self.assertIn("短标题", parsed.text)
        self.assertIn("扫描正文", parsed.text)
        self.assertEqual(parsed.metadata["pages_with_text"], 1)
        self.assertEqual(
            parsed.metadata["page_diagnostics"][0]["ocr_status"],
            "recognized",
        )

    def extract(self, text: str):
        chunk = ReportChunkData(
            chunk_index=0,
            page_start=1,
            page_end=1,
            paragraph_start=1,
            paragraph_end=10,
            char_start=0,
            char_end=len(text),
            text=text,
            text_hash="test",
            metadata={},
        )
        bundle = RuleBasedExtractor(list(DEFAULT_TERMS)).extract(chunk)
        self.assertEqual(validate_bundle(bundle), [])
        return bundle

    def test_maritime_entities_relations_and_ais_track_are_recovered(self) -> None:
        text = (
            "2026年12月4日05:30，蓝鲸联合演训指挥部（虚构）指挥"
            "海锋一号（虚构，舷号 F-TW-T01，MMSI 999000101）"
            "离开东岸甲训练港（虚构），驶往台湾南部海域（模拟区域）。\n"
            "07:00，海锋一号与云雀二号（虚构，舷号 F-TW-T02，"
            "MMSI 999000102）会合。\n\n"
            "AIS航迹记录：\n"
            "时间 | 船名 | MMSI | 纬度 | 经度 | SOG(节) | COG(度) | 航向(度) | 状态\n"
            "| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
            "| 2026-12-04 05:30 | 海锋一号 | 999000101 | 22.25N | 120.05E | 18 | 045 | 045 | 巡逻 |\n"
            "| 2026-12-04 06:10 | 海锋一号 | 999000101 | 22.33N | 120.08E | 16 | 160 | 160 | 转向 |\n"
            "| 2026-12-04 07:00 | 海锋一号 | 999000101 | 22.42N | 120.18E | 12 | 175 | 175 | 会合 |\n"
            "| 2026-12-04 07:00 | 云雀二号 | 999000102 | 22.43N | 120.19E | 11 | 180 | 180 | 会合 |\n"
        )

        bundle = self.extract(text)
        surface_by_id = {item.mention_id: item.surface for item in bundle.mentions}
        triples = {
            (
                surface_by_id[relation.subject_mention_id],
                relation.predicate_raw,
                surface_by_id[relation.object_mention_id],
            )
            for relation in bundle.relations
        }

        self.assertIn(
            ("蓝鲸联合演训指挥部", "指挥", "海锋一号"),
            triples,
        )
        self.assertIn(("海锋一号", "离开", "东岸甲训练港"), triples)
        self.assertIn(("海锋一号", "驶往", "台湾南部海域"), triples)
        self.assertIn(("海锋一号", "会合", "云雀二号"), triples)
        self.assertNotIn(
            ("海锋一号", "驶往", "东岸甲训练港"),
            triples,
        )

        tracks = [
            event
            for event in bundle.events
            if event.attributes.get("trigger") == "ais_track"
        ]
        self.assertEqual(len(tracks), 1)
        first_track = next(
            event for event in tracks if event.title.startswith("海锋一号")
        )
        self.assertEqual(first_track.attributes["point_count"], 3)
        self.assertEqual(
            first_track.attributes["points"][0]["timestamp"],
            "2026-12-04 05:30",
        )
        self.assertEqual(
            first_track.attributes["points"][-1]["heading"],
            "175",
        )

    def test_event_titles_are_structured_instead_of_copying_long_sentences(
        self,
    ) -> None:
        bundle = self.extract(
            "2026年12月4日06:40，海锋一号在台湾南部海域执行巡逻任务，"
            "航向120度、航速16节，并向蓝鲸联合演训指挥部报告。"
        )

        self.assertTrue(bundle.events)
        for event in bundle.events:
            self.assertLessEqual(len(event.title), 120)
            self.assertNotIn("120度", event.title)
            self.assertNotIn("16节", event.title)
            self.assertNotIn("2026年12月4日", event.title)

    def test_relation_event_title_is_short_and_structured(self) -> None:
        bundle = self.extract(
            "2026年12月4日05:30，海锋一号离开东岸甲训练港。"
        )
        relation_event = next(
            event for event in bundle.events if event.relation_ids
        )

        self.assertEqual(
            relation_event.title,
            "海锋一号离开东岸甲训练港",
        )

    def test_document_metadata_lines_do_not_become_events(self) -> None:
        bundle = self.extract(
            "蓝鲸联合演训情况通报（样本 TW-001）\n"
            "签发单位：海蓝观察站 签发时间：2026-12-05 08:30 "
            "数据性质：模拟测试\n"
            "2026年12月4日05:30，海锋一号离开东岸甲训练港。"
        )

        self.assertTrue(bundle.events)
        self.assertTrue(
            all(
                "签发单位" not in event.title
                and "情况通报" not in event.title
                for event in bundle.events
            )
        )

    def test_detachment_is_organization_and_action_phrase_is_not_entity(self) -> None:
        bundle = self.extract(
            "雷达保障分队负责对港区外围进行监视。"
        )
        mentions = {
            (item.surface, item.candidate_type)
            for item in bundle.mentions
        }

        self.assertIn(("雷达保障分队", "Organization"), mentions)
        self.assertNotIn(
            ("雷达保障分队负责对港", "Facility"),
            mentions,
        )

    def test_signal_phrase_is_not_an_equipment_entity(self) -> None:
        bundle = self.extract(
            "云雀二号向海锋一号发送识别信号。"
        )
        surfaces = {
            item.mention_id: item.surface for item in bundle.mentions
        }
        triples = {
            (
                surfaces[item.subject_mention_id],
                item.predicate_raw,
                surfaces[item.object_mention_id],
            )
            for item in bundle.relations
        }

        self.assertNotIn("识别信号", set(surfaces.values()))
        self.assertIn(
            ("云雀二号", "发送", "海锋一号"),
            triples,
        )

        bundle = self.extract(
            "“云雀二号向海锋一号发送识别信号”与"
            "“海锋一号接收云雀二号识别信号”应识别为同一信号交互，"
            "不能创建方向相反的两个事实。"
        )
        surfaces = {
            item.mention_id: item.surface for item in bundle.mentions
        }
        signal_relations = [
            item
            for item in bundle.relations
            if item.predicate_raw in {"发送", "接收"}
        ]
        self.assertTrue(signal_relations)
        for relation in signal_relations:
            self.assertEqual(relation.modality, "actual")
        send_relation = next(
            item
            for item in signal_relations
            if item.predicate_raw == "发送"
        )
        self.assertEqual(
            (
                surfaces[send_relation.subject_mention_id],
                surfaces[send_relation.object_mention_id],
            ),
            ("云雀二号", "海锋一号"),
        )
        self.assertEqual(bundle.events, [])

    def test_named_vessel_without_numeric_hull_suffix_is_equipment(self) -> None:
        bundle = self.extract(
            "2027年2月28日，北辰联合海上指挥部指挥白鹭号离开北辰训练港。"
        )
        mentions = [(item.surface, item.candidate_type) for item in bundle.mentions]

        self.assertIn(("白鹭号", "Equipment"), mentions)
        self.assertIn(("北辰联合海上指挥部", "Organization"), mentions)
        self.assertIn(("北辰训练港", "Facility"), mentions)

    def test_negated_entering_relation_keeps_vessel_as_subject(self) -> None:
        bundle = self.extract(
            "2027年3月1日，玄武保障中心否认赤潮号进入西湾锚地。"
        )
        surfaces = {item.mention_id: item.surface for item in bundle.mentions}
        relations = {
            (
                surfaces[item.subject_mention_id],
                item.predicate_raw,
                surfaces[item.object_mention_id],
                item.modality,
            )
            for item in bundle.relations
        }

        self.assertIn(("赤潮号", "进入", "西湾锚地", "denied"), relations)
        self.assertNotIn(
            ("玄武保障中心", "进入", "西湾锚地", "denied"),
            relations,
        )

    def test_large_table_metadata_keeps_bounded_previews(self) -> None:
        tables = [
            {
                "index": index,
                "row_count": 500,
                "column_count": 3,
                "rows": [["header-a", "header-b", "header-c"]]
                + [[str(row), "b", "c"] for row in range(499)],
            }
            for index in range(1, 21)
        ]

        metadata = _table_metadata(tables)

        self.assertEqual(metadata["table_count"], 20)
        self.assertEqual(metadata["table_row_count"], 10000)
        self.assertEqual(len(metadata["tables"]), MAX_TABLE_PREVIEWS)
        self.assertTrue(metadata["table_preview_truncated"])
        self.assertTrue(
            all(
                len(table["rows"]) <= MAX_TABLE_PREVIEW_ROWS
                for table in metadata["tables"]
            )
        )

    def test_taiwan_01_to_05_regression_extracts_auditable_facts(self) -> None:
        expected = {
            "01": (TAIWAN_01, {"成功舰", "高雄港"}, {"出发"}),
            "02": (TAIWAN_02, {"安平舰", "澎湖海域"}, {"驶往", "前往", "出发"}),
            "03": (TAIWAN_03, {"基隆舰", "苏澳港"}, {"出发"}),
            "04": (TAIWAN_04, {"Cheng Kung", "Hualien Port"}, {"departed"}),
            "05": (TAIWAN_05, {"基隆舰", "苏澳港"}, {"出发"}),
        }
        for _name, (text, surfaces, predicates) in expected.items():
            with self.subTest(name=_name):
                bundle = self.extract(text)
                extracted_surfaces = {item.surface for item in bundle.mentions}
                self.assertTrue(surfaces.issubset(extracted_surfaces))
                self.assertNotIn("发布单位", extracted_surfaces)
                self.assertNotIn("单位", extracted_surfaces)
                self.assertTrue(
                    predicates.intersection(
                        item.predicate_raw for item in bundle.relations
                    )
                )
                self.assertTrue(bundle.events)

        expected_02 = self.extract(TAIWAN_02)
        self.assertEqual(
            sum(1 for item in expected_02.relations if item.predicate_raw == "前往"),
            1,
        )

    def test_no_year_dates_use_anchor_year_and_support_cross_year_range(
        self,
    ) -> None:
        point = parse_temporal_expression(
            "12月4日05:30",
            ANCHOR,
        )
        self.assertEqual(point.granularity, "minute")
        self.assertEqual(
            point.normalized_start.isoformat(),
            "2026-12-03T21:30:00+00:00",
        )

        date_range = parse_temporal_expression(
            "12月4日傍晚至12月5日凌晨",
            ANCHOR,
        )
        self.assertEqual(date_range.expression_type, "absolute_range")
        self.assertEqual(
            date_range.normalized_start.isoformat(),
            "2026-12-04T10:00:00+00:00",
        )
        self.assertEqual(
            date_range.normalized_end.isoformat(),
            "2026-12-04T22:00:00+00:00",
        )

        cross_year = parse_temporal_expression(
            "12月31日至1月2日",
            ANCHOR,
        )
        self.assertEqual(
            cross_year.normalized_start.isoformat(),
            "2026-12-30T16:00:00+00:00",
        )
        self.assertEqual(
            cross_year.normalized_end.isoformat(),
            "2027-01-02T15:59:59.999000+00:00",
        )

        duration = parse_temporal_expression(
            "已连续巡逻约6小时",
            ANCHOR,
        )
        self.assertEqual(duration.expression_type, "duration")
        self.assertEqual(duration.granularity, "fuzzy_range")
        self.assertEqual(
            (duration.normalized_end - duration.normalized_start).total_seconds(),
            6 * 3600,
        )

    def test_model_and_rule_ids_do_not_collide_when_merged(self) -> None:
        quote = "蓝鲸指挥部指挥海锋一号驶往东岸港。"
        evidence = ExtractionEvidence(quote, 0, len(quote), 1, 1)

        def mention(
            mention_id: str,
            surface: str,
            entity_type: str,
            start: int,
            end: int,
        ) -> ExtractionMention:
            return ExtractionMention(
                mention_id=mention_id,
                surface=surface,
                candidate_type=entity_type,
                candidate_types=(entity_type,),
                attributes={"normalized": surface},
                evidence=ExtractionEvidence(
                    evidence.quote,
                    start,
                    end,
                    evidence.page_number,
                    evidence.paragraph_number,
                ),
                confidence=0.9,
            )

        def relation(
            relation_id: str,
            subject_id: str,
            predicate: str,
            object_id: str,
        ) -> ExtractionRelation:
            return ExtractionRelation(
                relation_id=relation_id,
                subject_mention_id=subject_id,
                predicate_raw=predicate,
                object_mention_id=object_id,
                time_expression="",
                modality="actual",
                source_stance="own_assessment",
                speaker_mention_id=None,
                roles={},
                evidence=evidence,
                confidence=0.9,
                credibility=0.6,
                certainty=0.7,
            )

        model_bundle = ExtractionBundle(
            mentions=[
                mention("m1", "蓝鲸指挥部", "Organization", 0, 5),
                mention("m2", "海锋一号", "Equipment", 7, 11),
            ],
            relations=[
                relation("r1", "m1", "指挥", "m2"),
            ],
        )
        rule_bundle = ExtractionBundle(
            mentions=[
                mention("m1", "海锋一号", "Equipment", 7, 11),
                mention("m2", "东岸港", "Facility", 13, 16),
            ],
            relations=[
                relation("r1", "m1", "驶往", "m2"),
            ],
        )

        merged = combine_model_and_rules(rule_bundle, model_bundle)
        mentions = {item.mention_id: item.surface for item in merged.mentions}
        triples = {
            (
                mentions[item.subject_mention_id],
                item.predicate_raw,
                mentions[item.object_mention_id],
            )
            for item in merged.relations
        }
        self.assertIn(("蓝鲸指挥部", "指挥", "海锋一号"), triples)
        self.assertIn(("海锋一号", "驶往", "东岸港"), triples)

    def test_planned_drill_event_keeps_modality_and_candidate_confidence(
        self,
    ) -> None:
        bundle = self.extract("海锋一号计划于12月6日上午实施联合通信演练。")
        event = next(item for item in bundle.events if item.event_type == "演训")
        self.assertEqual(event.attributes["modality"], "planned")
        self.assertLess(event.confidence, 0.9)
        self.assertEqual(event.time_expression, "12月6日上午")

    def test_report_pdf_uses_extracted_tables_without_false_failure(
        self,
    ) -> None:
        buffer = io.BytesIO()
        writer = PdfWriter()
        writer.add_blank_page(width=595, height=842)
        writer.write(buffer)
        table = {
            "source": "pdf",
            "index": 1,
            "page": 1,
            "row_count": 2,
            "column_count": 2,
            "rows": [
                ["时间", "状态"],
                ["2026-12-04 05:30", "巡逻"],
            ],
        }

        with (
            patch(
                "app.report_graph.document._pdf_tables",
                return_value=([table], [], []),
            ),
            patch(
                "app.report_graph.document.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={},
                    metadata={"recognized_pages": []},
                ),
            ),
        ):
            parsed = parse_report_file("table.pdf", buffer.getvalue())

        self.assertEqual(parsed.metadata["table_count"], 1)
        self.assertIn("2026-12-04 05:30", parsed.text)
        self.assertFalse(
            any(item["code"] == "pdf_table_warning" for item in parsed.warnings)
        )

    def test_pdf_full_page_false_table_is_filtered_and_ocr_labels_are_normalized(
        self,
    ) -> None:
        page_text = (
            "Taiwan Public Maritime Bulletin. Report ID TWN-AUD-04. "
            "Taiwan Navy vessel Cheng Kung departed Hualien Port."
        )
        self.assertTrue(
            _table_is_redundant(
                page_text,
                [
                    ["Taiwan Public", "Maritime Bulletin"],
                    ["Report ID TWN", "AUD-04"],
                    ["Taiwan Navy", "vessel Cheng Kung"],
                    ["departed", "Hualien Port"],
                    ["Taiwan", "Navy"],
                ],
            )
        )
        normalized, changes = normalize_ocr_text(
            "發人布單位: 台湾海军\nBGT: 台湾海军、基隆舰"
        )
        self.assertIn("发布单位: 台湾海军", normalized)
        self.assertIn("参与方：台湾海军、基隆舰", normalized)
        self.assertEqual(len(changes), 2)

    def test_scanned_report_pdf_uses_ocr_text(self) -> None:
        buffer = io.BytesIO()
        writer = PdfWriter()
        writer.add_blank_page(width=595, height=842)
        writer.write(buffer)

        with (
            patch(
                "app.report_graph.document._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.report_graph.document.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={
                        1: "2026年12月4日，海锋一号在台湾南部海域巡逻。\nBGT：海锋一号"
                    },
                    metadata={
                        "engine": "tesseract",
                        "recognized_pages": [1],
                    },
                ),
            ),
        ):
            parsed = parse_report_file("scanned.pdf", buffer.getvalue())

        self.assertIn("海锋一号", parsed.text)
        self.assertIn("参与方：海锋一号", parsed.text)
        self.assertEqual(parsed.metadata["pages_with_text"], 1)
        self.assertTrue(parsed.metadata["ocr_used"])
        self.assertFalse(parsed.metadata["ocr_required"])
        self.assertIn(
            "pdf_ocr_review_required",
            {item["code"] for item in parsed.warnings},
        )
        self.assertNotIn(
            "pdf_ocr",
            {item["code"] for item in parsed.warnings},
        )

    def test_pdf_body_honors_page_limit_and_ocr_cache_identity(self) -> None:
        writer = PdfWriter()
        for _ in range(3):
            writer.add_blank_page(width=300, height=400)
        buffer = io.BytesIO()
        writer.write(buffer)

        with (
            patch(
                "app.report_graph.document.MAX_DOCUMENT_PAGES",
                1,
            ),
            patch(
                "app.report_graph.document._pdf_tables",
                return_value=([], [], []),
            ),
            patch(
                "app.report_graph.document.ocr_pdf_pages",
                return_value=PdfOcrResult(
                    text_by_page={},
                    metadata={
                        "engine": "tesseract",
                        "recognized_pages": [],
                    },
                ),
            ) as ocr,
        ):
            parsed = parse_report_file("limited.pdf", buffer.getvalue())

        self.assertEqual(parsed.page_count, 3)
        self.assertEqual(parsed.metadata["processed_page_count"], 1)
        self.assertEqual(ocr.call_args.args[1], [1])
        self.assertIn(
            "pdf_page_limit",
            {item["code"] for item in parsed.warnings},
        )

        first_key = report_parser_cache_key(
            filename="a.pdf",
            file_fingerprint="hash",
            parser_version="parser",
        )
        with (
            patch("app.report_graph.document.PDF_OCR_DPI", 600),
            patch("app.report_graph.document.PDF_OCR_LANGUAGE", "chi_sim+eng"),
            patch("app.report_graph.document.MAX_DOCUMENT_OCR_PAGES", 10),
            patch("app.report_graph.document.PDF_OCR_MIN_TEXT_CHARS", 80),
            patch("app.report_graph.document.RAPID_OCR_TEXT_SCORE", 0.72),
        ):
            second_key = report_parser_cache_key(
                filename="a.pdf",
                file_fingerprint="hash",
                parser_version="parser",
            )
        self.assertNotEqual(first_key, second_key)

    @unittest.skipUnless(
        shutil.which("tesseract"),
        "Tesseract executable is not available in this host",
    )
    def test_real_tesseract_ocr_extracts_scanned_image_pdf(self) -> None:
        from PIL import Image, ImageDraw

        image = Image.new("RGB", (1800, 600), "white")
        draw = ImageDraw.Draw(image)
        draw.text((90, 180), "HF-1 leaves port at 07:00", fill="black")
        buffer = io.BytesIO()
        image.save(buffer, format="PDF", resolution=200)

        parsed = parse_report_file("scanned-real.pdf", buffer.getvalue())

        self.assertTrue(parsed.metadata["ocr_used"])
        self.assertIn("HF-1", parsed.text)
        self.assertIn(
            "ocr",
            " ".join(item["code"] for item in parsed.warnings).lower(),
        )


if __name__ == "__main__":
    unittest.main()
