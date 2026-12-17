# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from datetime import timedelta
import json
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.derivation import (
    DerivationRuleError,
    cleanup_derived_relations,
    compile_derivation_rule,
    list_derived_states,
    recompute_derived_states,
    restore_derived_relations,
)
from app.report_graph.models import (
    Assertion,
    AssertionEvidence,
    AssertionRelationMention,
    Entity,
    Evidence,
    Predicate,
    RelationMention,
    ReportDerivedState,
)
from app.report_graph.rules import create_rule_profile
from app.models import utc_now


SPACE_ID = "derivation-test"
GRAPH_ID = "graph-1"


class ReportGraphDerivationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.now = utc_now()
        self.subject = Entity(
            id="entity-ship",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Equipment",
            canonical_name="舰A",
            canonical_key="舰a",
            attributes_json={"readiness": 0.8},
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        self.location = Entity(
            id="entity-location",
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            entity_type="Location",
            canonical_name="北湾",
            canonical_key="北湾",
            status="active",
            review_status="approved",
            confidence=0.95,
        )
        self.db.add_all([self.subject, self.location])
        self.predicates = {}
        for index, name in enumerate(("驻泊", "补给", "出发")):
            predicate = Predicate(
                id=f"predicate-{index}",
                space_id=SPACE_ID,
                canonical_name=name,
                version=1,
            )
            self.db.add(predicate)
            self.predicates[name] = predicate
        self.db.flush()
        self.rule_document = {
            "schema_version": "1",
            "kind": "derivation",
            "name": "出港准备规则",
            "max_depth": 2,
            "rules": [
                {
                    "id": "departure-readiness",
                    "target_state": "准备出港",
                    "title_template": "{subject}{target_state}",
                    "subject_types": ["Equipment"],
                    "required_relations": [
                        {"predicate": "驻泊", "within_hours": 72},
                        {"predicate": "补给", "within_hours": 24},
                    ],
                    "forbidden_relations": [
                        {"predicate": "出发", "within_hours": 6},
                    ],
                    "attribute_conditions": [
                        {
                            "field": "readiness",
                            "operator": ">=",
                            "value": 0.7,
                        }
                    ],
                    "valid_hours": 12,
                    "confidence": 0.82,
                },
                {
                    "id": "departure-ready",
                    "target_state": "可出航",
                    "title_template": "{subject}{target_state}",
                    "subject_types": ["Equipment"],
                    "required_derived_states": [
                        {"rule_id": "departure-readiness", "within_hours": 12}
                    ],
                    "valid_hours": 6,
                    "confidence": 0.76,
                },
            ],
        }
        self.profile = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="出港准备规则",
            file_name="derivation.json",
            media_type="application/json",
            content=json.dumps(self.rule_document, ensure_ascii=False),
            created_by="tester",
            metadata_json=compile_derivation_rule(
                json.dumps(self.rule_document, ensure_ascii=False)
            ).metadata,
            active=True,
        )
        self.db.commit()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def _add_assertion(self, predicate_name: str, *, assertion_id: str) -> Assertion:
        assertion = Assertion(
            id=assertion_id,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            subject_entity_id=self.subject.id,
            predicate_id=self.predicates[predicate_name].id,
            object_entity_id=self.location.id,
            extraction_run_id="run-1",
            report_version_id="version-1",
            occurred_at=self.now - timedelta(hours=1),
            valid_from=self.now - timedelta(hours=1),
            status="published",
            confidence=0.95,
            assertion_key=f"assertion-key-{assertion_id}",
            fact_key=f"fact-key-{assertion_id}",
            modality="actual",
            source_stance="own_assessment",
            version=1,
        )
        evidence = Evidence(
            id=f"evidence-{assertion_id}",
            space_id=SPACE_ID,
            report_id="report-1",
            chunk_id="chunk-1",
            char_start=0,
            char_end=8,
            quote=f"舰A{predicate_name}北湾",
        )
        self.db.add_all([assertion, evidence])
        self.db.flush()
        self.db.add(
            AssertionEvidence(
                assertion_id=assertion.id,
                evidence_id=evidence.id,
            )
        )
        self.db.commit()
        return assertion

    def test_dependency_chain_is_deterministic_and_idempotent(self) -> None:
        self._add_assertion("驻泊", assertion_id="assertion-berth")
        self._add_assertion("补给", assertion_id="assertion-supply")
        first = recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self.assertEqual(first["created"], 2)
        states = list_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
        )
        by_type = {item["state_type"]: item for item in states}
        self.assertEqual(set(by_type), {"准备出港", "可出航"})
        self.assertTrue(by_type["可出航"]["input_fact_ids"])
        self.assertEqual(
            set(by_type["可出航"]["input_fact_versions"]),
            set(by_type["可出航"]["input_fact_ids"]),
        )
        self.assertEqual(len(by_type["可出航"]["evidence_ids"]), 2)
        self.assertTrue(by_type["可出航"]["rule_checksum"])
        self.assertEqual(by_type["可出航"]["status"], "inferred")

        second = recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self.assertEqual(second["created"], 0)
        self.assertEqual(second["updated"], 2)
        self.assertEqual(
            self.db.scalar(select(ReportDerivedState).with_only_columns(ReportDerivedState.id).limit(1))
            is not None,
            True,
        )
        self.assertEqual(
            len(
                self.db.scalars(
                    select(ReportDerivedState).where(
                        ReportDerivedState.space_id == SPACE_ID
                    )
                ).all()
            ),
            2,
        )

    def test_forbidden_or_missing_input_withdraws_chain(self) -> None:
        self._add_assertion("驻泊", assertion_id="assertion-berth")
        self._add_assertion("补给", assertion_id="assertion-supply")
        recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self._add_assertion("出发", assertion_id="assertion-departed")
        result = recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self.assertEqual(result["withdrawn"], 2)
        states = list_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
        )
        self.assertTrue(all(item["status"] == "withdrawn" for item in states))

    def test_attribute_threshold_is_enforced_without_guessing(self) -> None:
        self._add_assertion("驻泊", assertion_id="assertion-berth")
        self._add_assertion("补给", assertion_id="assertion-supply")
        self.subject.attributes_json = {"readiness": 0.2}
        self.db.commit()
        result = recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self.assertEqual(result["created"], 0)
        self.assertEqual(
            list_derived_states(
                self.db,
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
            ),
            [],
        )

    def test_conflicted_input_fact_does_not_generate_derived_state(self) -> None:
        self._add_assertion("驻泊", assertion_id="assertion-berth")
        self._add_assertion("补给", assertion_id="assertion-supply")
        conflicted = self._add_assertion(
            "驻泊",
            assertion_id="assertion-berth-conflict",
        )
        conflicted.support_count = 0
        conflicted.contradict_count = 1
        self.db.commit()
        result = recompute_derived_states(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            now=self.now,
        )
        self.db.commit()
        self.assertEqual(result["created"], 0)
        self.assertEqual(
            list_derived_states(
                self.db,
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
            ),
            [],
        )

    def test_cycle_and_depth_are_rejected_at_compile_time(self) -> None:
        cyclic = {
            "schema_version": "1",
            "kind": "derivation",
            "name": "循环规则",
            "max_depth": 2,
            "rules": [
                {
                    "id": "a",
                    "target_state": "状态A",
                    "required_derived_states": [{"rule_id": "b"}],
                },
                {
                    "id": "b",
                    "target_state": "状态B",
                    "required_derived_states": [{"rule_id": "a"}],
                },
            ],
        }
        with self.assertRaises(DerivationRuleError):
            compile_derivation_rule(json.dumps(cyclic, ensure_ascii=False))
        too_deep = {
            **self.rule_document,
            "max_depth": 1,
        }
        with self.assertRaises(DerivationRuleError):
            compile_derivation_rule(json.dumps(too_deep, ensure_ascii=False))

    def test_time_budget_stops_expansion_without_creating_states(self) -> None:
        self._add_assertion("驻泊", assertion_id="assertion-berth")
        self._add_assertion("补给", assertion_id="assertion-supply")
        with patch(
            "app.report_graph.derivation.DERIVATION_TIME_BUDGET_SECONDS",
            -1.0,
        ):
            result = recompute_derived_states(
                self.db,
                space_id=SPACE_ID,
                graph_id=GRAPH_ID,
                now=self.now,
            )
        self.db.commit()
        self.assertEqual(result["created"], 0)
        self.assertTrue(any("时间预算" in item["message"] for item in result["warnings"]))

    def test_historical_derived_relation_cleanup_preserves_evidence(self) -> None:
        evidence = Evidence(
            id="evidence-derived",
            space_id=SPACE_ID,
            report_id="report-1",
            chunk_id="chunk-1",
            char_start=0,
            char_end=8,
            quote="舰A准备出港",
        )
        relation = RelationMention(
            id="relation-derived",
            space_id=SPACE_ID,
            report_id="report-1",
            chunk_id="chunk-1",
            subject_mention_id="mention-1",
            predicate_raw="准备出港",
            canonical_predicate="出发",
            object_mention_id="mention-2",
            evidence_id=evidence.id,
            status="review",
        )
        assertion = self._add_assertion("出发", assertion_id="assertion-mis-extracted")
        self.db.add_all([evidence, relation])
        self.db.flush()
        self.db.add(
            AssertionRelationMention(
                assertion_id=assertion.id,
                relation_mention_id=relation.id,
            )
        )
        self.db.commit()
        dry_run = cleanup_derived_relations(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            apply=False,
        )
        self.assertEqual(dry_run["candidate_count"], 1)
        applied = cleanup_derived_relations(
            self.db,
            space_id=SPACE_ID,
            graph_id=GRAPH_ID,
            apply=True,
        )
        self.db.commit()
        self.assertEqual(applied["assertion_count"], 1)
        self.db.refresh(relation)
        self.db.refresh(assertion)
        self.assertEqual(relation.status, "withdrawn")
        self.assertEqual(assertion.status, "withdrawn")
        self.assertIsNotNone(self.db.get(Evidence, "evidence-derived"))
        self.assertEqual(applied["candidates"][0]["previous_status"], "review")
        restored = restore_derived_relations(
            self.db,
            candidates=applied["candidates"],
        )
        self.db.commit()
        self.db.refresh(relation)
        self.db.refresh(assertion)
        self.assertEqual(restored["restored_relations"], 1)
        self.assertEqual(relation.status, "review")
        self.assertEqual(assertion.status, "published")


if __name__ == "__main__":
    unittest.main()
