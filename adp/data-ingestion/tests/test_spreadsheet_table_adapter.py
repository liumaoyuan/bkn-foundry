# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import io
import json
import unittest
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

from fastapi import FastAPI
from openpyxl import Workbook
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

from app.database import get_db
from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.adapter_rules import (
    AdapterRuleError,
    adapter_rule_example,
    compile_adapter_rule,
    compile_natural_language_adapter_draft,
    looks_like_adapter_rule,
)
from app.report_graph.document import parse_report_file
from app.report_graph.models import Assertion, Entity, ReportEvent
from app.report_graph.repository import graph_overview
from app.report_graph.router import router
from app.report_graph.rules import (
    RuleSelection,
    compile_rule_execution_plan,
    create_rule_profile,
    resolve_no_agent_rule_profile,
    rule_catalog,
    validate_rule_selection_for_input,
)
from app.report_graph.schemas import ReportIngestOptions
from app.report_graph.security import Viewer
from app.report_graph.service import create_report_run, process_extraction_run
from app.storage import storage


SPACE_ID = "table-rule-test"


def table_rule(
    *,
    source: dict | None = None,
    extra_columns: dict[str, list[str]] | None = None,
    entities: list[dict] | None = None,
    events: list[dict] | None = None,
    relations: list[dict] | None = None,
    lookups: list[dict] | None = None,
    dedup: dict | None = None,
) -> dict:
    columns = {
        "ship_no": ["舷号", "舰号"],
        "unit": ["单位"],
        "location": ["地点"],
        "start": ["开始时间"],
        "end": ["结束时间"],
        "activity": ["活动"],
    }
    columns.update(extra_columns or {})
    return {
        "schema_version": "1",
        "kind": "adapter_rule",
        "name": "通用军事表格测试规则",
        "adapter": "spreadsheet_table",
        "application_mode": "extend",
        "source": source
        or {
            "file_types": ["csv", "xlsx", "xlsm"],
            "sheet_mode": "all",
            "sheets": [],
            "header_row": 1,
        },
        "columns": columns,
        "entities": entities
        if entities is not None
        else [
            {
                "ref": "ship",
                "type": "Equipment",
                "name": "{ship_no}",
                "identity": ["ship_no"],
                "attributes": ["ship_no", "unit"],
            },
            {
                "ref": "location",
                "type": "Location",
                "name": "{location}",
                "identity": ["location"],
                "attributes": ["location"],
            },
        ],
        "events": events
        if events is not None
        else [
            {
                "ref": "activity_event",
                "type": "{activity}",
                "title": "{ship_no}{activity}",
                "start": "start",
                "end": "end",
                "participants": ["ship"],
                "location": "location",
            }
        ],
        "relations": relations
        if relations is not None
        else [
            {
                "subject": "ship",
                "predicate": "位于",
                "object": "location",
                "modality": "actual",
                "when": "location is not empty",
            }
        ],
        "lookups": lookups or [],
        "dedup": dedup
        or {
            "entity_key": ["type", "identity"],
            "event_key": ["ship_no", "start", "end", "location", "activity"],
            "location_geometry_tolerance": 0.0005,
            "location_merge_policy": "merge",
        },
    }


def compile_rule(payload: dict):
    return compile_adapter_rule(
        json.dumps(payload, ensure_ascii=False),
        file_name="table-rule.json",
    )


class SpreadsheetTableAdapterTests(unittest.TestCase):
    def test_template_is_valid_and_exposes_table_execution_plan(self) -> None:
        example = adapter_rule_example("spreadsheet_table", "yaml")
        compiled = compile_adapter_rule(example["content"])
        self.assertEqual(compiled.adapter, "spreadsheet_table")
        self.assertTrue(looks_like_adapter_rule(example["content"]))
        self.assertEqual(
            compiled.metadata["applicable_file_types"],
            ["csv", "xlsx", "xlsm", "zip"],
        )
        self.assertIn("source", compiled.document.model_dump())
        plan = compile_rule_execution_plan(
            RuleSelection(
                source="user",
                rule_profile_id="plan-test",
                version="user-rule-plan-test-v1",
                checksum=compiled.checksum,
                name="通用表计划",
                content=compiled.normalized_content,
                priority=0,
                rule_format="adapter-v1",
                metadata={
                    "application_mode": compiled.application_mode,
                    "file_name": "table.yaml",
                },
            )
        )
        self.assertEqual(plan.adapter, "spreadsheet_table")
        self.assertEqual(plan.source_schema["sheets"], ["舰艇动态"])
        self.assertEqual(plan.record_mapping["columns"]["ship_no"][0], "舷号")
        self.assertFalse(plan.safety_policy["arbitrary_code"])

    def test_csv_maps_entities_events_relations_and_deduplicates_rows(self) -> None:
        rule = compile_rule(table_rule())
        content = (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
            "101,东海舰队,左营港,2026-12-02 08:00,2026-12-02 17:00,靠泊\n"
            "101,东海舰队,左营港,2026-12-02 08:00,2026-12-02 17:00,靠泊\n"
        ).encode("utf-8")
        parsed = parse_report_file("activity.csv", content, adapter_rule=rule)
        self.assertEqual(len(parsed.deterministic_records), 2)
        self.assertEqual(parsed.metadata["adapter"], "spreadsheet_table")
        self.assertEqual(parsed.metadata["event_count"], 2)
        self.assertEqual(parsed.metadata["relation_count"], 2)
        self.assertEqual(parsed.metadata["duplicate_event_count"], 1)
        self.assertEqual(parsed.metadata["dedup_count"], 1)
        self.assertEqual(parsed.metadata["mapped_columns"]["ship_no"], "舰号")
        self.assertEqual(parsed.metadata["recognized_headers"][0]["headers"][0], "舰号")
        first = parsed.deterministic_records[0]
        self.assertEqual(
            [(item.entity_type, item.surface) for item in first.mentions],
            [("Equipment", "101"), ("Location", "左营港")],
        )
        self.assertEqual(first.relations[0].predicate_raw, "位于")
        self.assertEqual(first.relations[0].modality, "actual")
        location = first.mentions[1]
        self.assertTrue(location.attributes["location_identity"])
        self.assertEqual(location.attributes["source_row"], 2)
        self.assertIn("field_evidence", location.attributes)
        self.assertEqual(
            first.attributes["table_row_values"]["activity"],
            "靠泊",
        )

    def test_entities_only_wide_table_does_not_create_events(self) -> None:
        payload = table_rule(events=[], relations=[])
        content = (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
            "202,东海舰队,马公港,2026-12-03 08:00,2026-12-03 17:00,出港\n"
        ).encode("utf-8")
        parsed = parse_report_file(
            "wide.csv",
            content,
            adapter_rule=compile_rule(payload),
        )
        self.assertEqual(len(parsed.deterministic_records), 2)
        self.assertTrue(
            all(not item.create_event for item in parsed.deterministic_records)
        )
        self.assertEqual(parsed.metadata["event_count"], 0)
        self.assertEqual(parsed.metadata["relation_count"], 0)
        self.assertEqual(parsed.metadata["entity_count"], 4)

    def test_missing_columns_and_invalid_rules_fail_explicitly(self) -> None:
        rule = compile_rule(table_rule())
        content = (
            "舰号,单位,开始时间,结束时间,活动\n"
            "101,东海舰队,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
        ).encode("utf-8")
        with self.assertRaises(ValueError) as context:
            parse_report_file("missing.csv", content, adapter_rule=rule)
        self.assertIn("缺少必需列", str(context.exception))
        self.assertIn("location", str(context.exception))

        invalid_reference = table_rule(
            entities=[
                {
                    "ref": "ship",
                    "type": "Equipment",
                    "name": "{missing_column}",
                }
            ]
        )
        with self.assertRaises(AdapterRuleError):
            compile_rule(invalid_reference)

        invalid_predicate = table_rule(
            relations=[
                {
                    "subject": "ship",
                    "predicate": "任意脚本执行",
                    "object": "location",
                }
            ]
        )
        with self.assertRaises(AdapterRuleError):
            compile_rule(invalid_predicate)

        invalid_condition = table_rule(
            relations=[
                {
                    "subject": "ship",
                    "predicate": "位于",
                    "object": "location",
                    "when": "location matches '(unclosed'",
                }
            ]
        )
        with self.assertRaises(AdapterRuleError):
            compile_rule(invalid_condition)

    def test_xlsx_multisheet_lookup_enriches_rows(self) -> None:
        workbook = Workbook()
        ledger = workbook.active
        ledger.title = "舰艇台账"
        ledger.append(["舰号", "单位"])
        ledger.append(["101", "东海舰队"])
        dynamics = workbook.create_sheet("舰艇动态")
        dynamics.append(["舰号", "地点", "开始时间", "结束时间", "活动"])
        dynamics.append(["101", "左营港", "2026-12-01 08:00", "2026-12-01 17:00", "靠泊"])
        buffer = io.BytesIO()
        workbook.save(buffer)
        payload = table_rule(
            source={
                "file_types": ["xlsx"],
                "sheet_mode": "selected",
                "sheets": ["舰艇动态"],
                "header_row": 1,
            },
            lookups=[
                {
                    "sheet": "舰艇动态",
                    "key": "ship_no",
                    "lookup_sheet": "舰艇台账",
                    "lookup_key": "ship_no",
                    "columns": ["unit"],
                }
            ],
        )
        parsed = parse_report_file(
            "multi.xlsx",
            buffer.getvalue(),
            adapter_rule=compile_rule(payload),
        )
        self.assertEqual(len(parsed.deterministic_records), 1)
        ship = parsed.deterministic_records[0].mentions[0]
        self.assertEqual(ship.attributes["unit"], "东海舰队")
        self.assertEqual(ship.attributes["table_lookups"][0]["sheet"], "舰艇台账")
        self.assertEqual(
            ship.attributes["field_evidence"]["unit"]["source"],
            "multi.xlsx#舰艇台账!key:101",
        )

    def test_zip_processes_tabular_members_and_skips_duplicate_files(self) -> None:
        rule = compile_rule(table_rule())
        first = (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
        ).encode("utf-8")
        second = (
            "舰号,单位,地点,开始时间,结束时间,活动\n"
            "202,东海舰队,马公港,2026-12-03 08:00,2026-12-03 17:00,出港\n"
        ).encode("utf-8")
        buffer = io.BytesIO()
        with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
            archive.writestr("a.csv", first)
            archive.writestr("copy/a.csv", first)
            archive.writestr("b.csv", second)
        parsed = parse_report_file(
            "tables.zip",
            buffer.getvalue(),
            adapter_rule=rule,
        )
        self.assertEqual(len(parsed.deterministic_records), 2)
        self.assertEqual(parsed.metadata["duplicate_file_count"], 1)
        self.assertEqual(
            {
                mention.surface
                for record in parsed.deterministic_records
                for mention in record.mentions
                if mention.entity_type == "Location"
            },
            {"左营港", "马公港"},
        )

    def test_location_geometry_normalization_and_far_apart_same_name(self) -> None:
        payload = table_rule(
            extra_columns={
                "polygon": ["多边形"],
                "central": ["中心坐标"],
            },
            entities=[
                {
                    "ref": "ship",
                    "type": "Equipment",
                    "name": "{ship_no}",
                    "identity": ["ship_no"],
                },
                {
                    "ref": "location",
                    "type": "Location",
                    "name": "{location}",
                    "identity": ["location"],
                    "attributes": ["location", "polygon", "central"],
                },
            ],
        )
        rule = compile_rule(payload)
        content = (
            "舰号,单位,地点,开始时间,结束时间,活动,多边形,中心坐标\n"
            "101,东海舰队,东区,2026-12-01 08:00,2026-12-01 17:00,巡逻,"
            "\"120,20;121,20;121,21;120,21;120,20\",\n"
            "102,东海舰队,东区,2026-12-02 08:00,2026-12-02 17:00,巡逻,"
            "\"121,21;120,21;120,20;121,20;121,21\",\n"
            "103,东海舰队,东区,2026-12-03 08:00,2026-12-03 17:00,巡逻,,\"130,30\"\n"
        ).encode("utf-8")
        parsed = parse_report_file("locations.csv", content, adapter_rule=rule)
        locations = [
            mention
            for record in parsed.deterministic_records
            for mention in record.mentions
            if mention.entity_type == "Location"
        ]
        self.assertEqual(len(locations), 3)
        self.assertEqual(
            locations[0].attributes["location_identity"],
            locations[1].attributes["location_identity"],
        )
        self.assertNotEqual(
            locations[0].attributes["location_identity"],
            locations[2].attributes["location_identity"],
        )
        self.assertNotEqual(locations[0].surface, locations[2].surface)

    def test_natural_language_spreadsheet_draft_is_reviewable(self) -> None:
        draft = compile_natural_language_adapter_draft(
            "工作表：舰艇动态\n"
            "表头行：1\n"
            "列 ship_no：舷号、舰号\n"
            "列 location：地点\n"
            "列 start：开始时间\n"
            "列 activity：活动\n"
            "实体 ship：Equipment | {ship_no} | ship_no | ship_no\n"
            "实体 location：Location | {location} | location | location\n"
            "事件 activity_event：{activity} | {ship_no}{activity} | start | | ship | location\n"
            "关系：ship | 位于 | location | actual",
            adapter="spreadsheet_table",
            name="自然语言表格规则",
        )
        self.assertEqual(draft["adapter"], "spreadsheet_table")
        self.assertTrue(draft["requires_confirmation"])
        self.assertGreaterEqual(draft["recognized_items"], 8)
        compiled = compile_adapter_rule(draft["content"])
        self.assertEqual(compiled.adapter, "spreadsheet_table")

    def test_rule_catalog_preview_and_compatibility_fail_fast(self) -> None:
        engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        db = factory()
        try:
            compiled_rule = compile_rule(table_rule())
            profile = create_rule_profile(
                db,
                space_id=SPACE_ID,
                name="通用表格规则",
                file_name="table.yaml",
                media_type="application/yaml",
                content=compiled_rule.normalized_content,
                created_by="analyst",
                metadata_json={
                    "rule_format": "adapter-v1",
                    "adapter": "spreadsheet_table",
                    "application_mode": "extend",
                    "applicable_file_types": compiled_rule.metadata[
                        "applicable_file_types"
                    ],
                },
                active=True,
            )
            db.commit()
            catalog = rule_catalog(db, space_id=SPACE_ID)
            self.assertEqual(
                {item["key"] for item in catalog["templates"]},
                {
                    "document_text",
                    "shooting_bulletin",
                    "annotated_image",
                    "spreadsheet_table",
                    "derivation",
                },
            )
            profile_payload = catalog["user_profiles"][0]
            self.assertEqual(profile_payload["adapter"], "spreadsheet_table")
            self.assertTrue(profile_payload["preview_supported"])

            selection = resolve_no_agent_rule_profile(
                db,
                space_id=SPACE_ID,
                profile_id=profile.id,
            )
            validate_rule_selection_for_input(
                selection,
                filename="sample.csv",
            )
            validate_rule_selection_for_input(
                selection,
                filename="sample.zip",
                archive_group="tabular_group",
                member_suffixes=[".csv", ".xlsx"],
            )
            with self.assertRaises(ValueError):
                validate_rule_selection_for_input(
                    selection,
                    filename="sample.png",
                )

            app = FastAPI()

            @app.middleware("http")
            async def set_space(request, call_next):
                request.state.data_space_id = SPACE_ID
                return await call_next(request)

            app.include_router(router)
            app.dependency_overrides[get_db] = lambda: db
            client = TestClient(app)
            upload_response = client.post(
                "/api/report-graph/rules",
                files={
                    "file": (
                        "table.yaml",
                        adapter_rule_example("spreadsheet_table", "yaml")["content"],
                        "application/yaml",
                    )
                },
            )
            self.assertEqual(upload_response.status_code, 201, upload_response.text)
            uploaded_payload = upload_response.json()
            self.assertEqual(uploaded_payload["rule_format"], "adapter-v1")
            self.assertEqual(uploaded_payload["adapter"], "spreadsheet_table")
            self.assertEqual(
                uploaded_payload["applicable_file_types"],
                ["csv", "xlsx", "xlsm", "zip"],
            )
            sample = (
                "舰号,单位,地点,开始时间,结束时间,活动\n"
                "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
                "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
            ).encode("utf-8")
            response = client.post(
                "/api/report-graph/rules/preview",
                files={"file": ("sample.csv", sample, "text/csv")},
                data={"rule_profile_id": profile.id},
            )
            self.assertEqual(response.status_code, 200, response.text)
            body = response.json()
            self.assertEqual(body["rule"]["adapter"], "spreadsheet_table")
            self.assertEqual(body["counts"]["entities"], 2)
            self.assertEqual(body["counts"]["events"], 1)
            self.assertEqual(body["counts"]["relations"], 1)
            self.assertEqual(body["counts"]["dedup"], 1)
            self.assertEqual(body["metadata"]["mapped_columns"]["location"], "地点")
            self.assertTrue(body["metadata"]["recognized_headers"])
        finally:
            db.close()
            engine.dispose()

    def test_spreadsheet_run_reuses_alignment_evidence_and_graph_chain(self) -> None:
        engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        db = factory()
        values: dict[str, bytes] = {}
        try:
            compiled = compile_rule(table_rule())
            profile = create_rule_profile(
                db,
                space_id=SPACE_ID,
                name="通用表格全链路规则",
                file_name="table.yaml",
                media_type="application/yaml",
                content=compiled.normalized_content,
                created_by="analyst",
                metadata_json={
                    **compiled.metadata,
                    "file_name": "table.yaml",
                    "media_type": "application/yaml",
                },
                active=True,
            )
            db.commit()
            csv_data = (
                "舰号,单位,地点,开始时间,结束时间,活动\n"
                "101,东海舰队,左营港,2026-12-01 08:00,2026-12-01 17:00,靠泊\n"
                "101,东海舰队,左营港,2026-12-02 08:00,2026-12-02 17:00,靠泊\n"
                "101,东海舰队,左营港,2026-12-02 08:00,2026-12-02 17:00,靠泊\n"
            ).encode("utf-8")

            def save_bytes(_kind, _run_id, _filename, content):
                uri = f"memory://{len(values) + 1}"
                values[uri] = content
                return uri

            with (
                patch.object(storage, "save_bytes", side_effect=save_bytes),
                patch.object(
                    storage,
                    "read_bytes",
                    side_effect=lambda uri: values[uri],
                ),
            ):
                created = create_report_run(
                    db,
                    space_id=SPACE_ID,
                    filename="activity.csv",
                    content=csv_data,
                    options=ReportIngestOptions(
                        title="舰艇活动表",
                        graph_id="default",
                        extraction_mode="rules",
                        rule_profile_id=profile.id,
                        rule_source="user",
                        rule_version=f"user-rule-{profile.id}-v{profile.version}",
                        rule_checksum=profile.checksum,
                        rule_format="adapter-v1",
                        rule_adapter="spreadsheet_table",
                        rule_application_mode="extend",
                    ),
                    viewer=Viewer(subject="analyst", is_admin=True),
                )
                self.assertEqual(
                    created.run.stage_status["rule_profile"]["execution_plan"][
                        "adapter"
                    ],
                    "spreadsheet_table",
                )
                result = process_extraction_run(
                    db,
                    run_id=created.run.id,
                    space_id=SPACE_ID,
                )

            self.assertIn(result.run.status, {"success", "success_with_warnings"})
            self.assertEqual(result.counts["events"], 2)
            self.assertEqual(result.counts["relations"], 2)
            assertions = list(db.scalars(select(Assertion)).all())
            self.assertEqual(len(assertions), 2)
            self.assertTrue(all(item.modality == "actual" for item in assertions))
            events = list(db.scalars(select(ReportEvent)).all())
            self.assertEqual(len(events), 2)
            self.assertTrue(
                all(
                    item.time_start is not None
                    and item.time_end is not None
                    and item.time_end > item.time_start
                    for item in events
                )
            )
            self.assertTrue(
                all(
                    (item.attributes_json or {}).get("rule_checksum")
                    == compiled.checksum
                    for item in events
                )
            )
            location = db.scalar(
                select(Entity).where(Entity.canonical_name == "左营港")
            )
            self.assertIsNotNone(location)
            self.assertTrue((location.attributes_json or {}).get("location_identity"))
            self.assertEqual(
                (location.attributes_json or {}).get("source_file"),
                "activity.csv",
            )
            overview = graph_overview(
                db,
                space_id=SPACE_ID,
                viewer=Viewer(subject="analyst", is_admin=True),
                graph_id="default",
                include_events=True,
            )
            self.assertGreaterEqual(len(overview["nodes"]), 3)
            self.assertEqual(
                len(
                    [
                        edge
                        for edge in overview["edges"]
                        if edge.get("kind") != "event"
                    ]
                ),
                2,
            )
        finally:
            db.close()
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
