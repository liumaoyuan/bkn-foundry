# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class RuleExecutionPlan:
    """Internal, backward-compatible execution plan for every rule family."""

    adapter: str
    application_mode: str
    source_schema: dict[str, Any] = field(default_factory=dict)
    record_mapping: dict[str, Any] = field(default_factory=dict)
    semantic_rules: dict[str, Any] = field(default_factory=dict)
    dedup_policy: dict[str, Any] = field(default_factory=dict)
    safety_policy: dict[str, Any] = field(default_factory=dict)
    rule_version: str = ""
    rule_profile_id: str = ""
    rule_checksum: str = ""
    rule_format: str = ""
    rule_mode: str = ""

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _safety_policy() -> dict[str, Any]:
    from .adapter_rules import (
        ADAPTER_MAX_ALIASES,
        ADAPTER_MAX_CONTENT_BYTES,
        ADAPTER_MAX_COLUMNS,
        ADAPTER_MAX_PATTERNS,
        ADAPTER_MAX_PATTERN_LENGTH,
    )
    from .structured_rules import MAX_PATTERNS_PER_RULE, MAX_TERMS_PER_RULE

    return {
        "required_evidence": True,
        "source_trace_required": True,
        "arbitrary_code": False,
        "network_access": False,
        "database_ddl": False,
        "max_rule_bytes": ADAPTER_MAX_CONTENT_BYTES,
        "max_pattern_length": ADAPTER_MAX_PATTERN_LENGTH,
        "max_rules_per_kind": 200,
        "max_patterns_per_rule": min(ADAPTER_MAX_PATTERNS, MAX_PATTERNS_PER_RULE),
        "max_terms_per_rule": MAX_TERMS_PER_RULE,
        "max_aliases": ADAPTER_MAX_ALIASES,
        "max_table_columns": ADAPTER_MAX_COLUMNS,
    }


def default_execution_plan(
    *,
    version: str,
    checksum: str,
    rule_mode: str = "agent",
) -> RuleExecutionPlan:
    return RuleExecutionPlan(
        adapter="document_text",
        application_mode="builtin",
        source_schema={
            "file_types": ["txt", "md", "docx", "pdf", "zip"],
        },
        record_mapping={
            "mention_schema": "mentions",
            "relation_schema": "relations",
            "event_schema": "events",
        },
        semantic_rules={"source": "platform_default"},
        dedup_policy={"file_task": "fingerprint_rule_graph_scope"},
        safety_policy=_safety_policy(),
        rule_version=version,
        rule_checksum=checksum,
        rule_format="default",
        rule_mode=rule_mode,
    )


def structured_execution_plan(
    *,
    pack: Any,
    version: str,
    profile_id: str,
    checksum: str,
    rule_mode: str = "no_agent",
) -> RuleExecutionPlan:
    return RuleExecutionPlan(
        adapter="document_text",
        application_mode=str(pack.application_mode),
        source_schema={
            "file_types": ["txt", "md", "docx", "pdf", "zip"],
        },
        record_mapping={
            "mention_schema": "mentions",
            "relation_schema": "relations",
            "event_schema": "events",
        },
        semantic_rules={
            "entity_rule_count": len(pack.entity_rules),
            "relation_rule_count": len(pack.relation_rules),
            "event_rule_count": len(pack.event_rules),
            "exclusion_pattern_count": len(pack.exclusion_patterns),
            "canonical_checksum": str(pack.checksum),
        },
        dedup_policy={"file_task": "fingerprint_rule_graph_scope"},
        safety_policy=_safety_policy(),
        rule_version=version,
        rule_profile_id=profile_id,
        rule_checksum=checksum,
        rule_format="structured-v1",
        rule_mode=rule_mode,
    )


def adapter_execution_plan(
    *,
    compiled: Any,
    version: str,
    profile_id: str,
    checksum: str,
    rule_mode: str = "no_agent",
) -> RuleExecutionPlan:
    document = compiled.document
    adapter = compiled.adapter
    source_schema: dict[str, Any] = {
        "file_types": compiled.applicable_file_types,
    }
    record_mapping: dict[str, Any] = {}
    dedup_policy: dict[str, Any] = {}

    if adapter == "shooting_bulletin":
        source_schema.update(
            {
                "sheet_mode": "all",
                "header_row": 1,
            }
        )
        record_mapping = {
            "field_aliases": document.field_aliases,
            "required_columns": document.required_columns,
            "geometry_tolerance": document.geometry_tolerance,
        }
        dedup_policy = {
            "merge_policy": document.merge_policy,
            "file_task": "fingerprint_rule_graph_scope",
            "location": "canonical_name_geometry_tolerance",
        }
    elif adapter == "annotated_image":
        record_mapping = {
            "hull_patterns": document.hull_patterns,
            "ship_classes": document.ship_classes,
            "activities": document.activities,
            "locations": document.locations,
            "exclusions": document.exclusions,
            "thresholds": document.thresholds,
        }
        dedup_policy = {
            "merge_policy": document.merge_policy,
            "duplicate_text_distance_px": document.thresholds.get(
                "duplicate_text_distance_px"
            ),
        }
    elif adapter == "spreadsheet_table":
        source = document.source
        source_schema = source.model_dump(mode="json") if source is not None else {}
        source_schema["file_types"] = compiled.applicable_file_types
        record_mapping = {
            "columns": document.columns,
            "entities": [
                item.model_dump(mode="json", by_alias=True)
                for item in document.entities
            ],
            "events": [
                item.model_dump(mode="json", by_alias=True)
                for item in document.events
            ],
            "relations": [
                item.model_dump(mode="json", by_alias=True)
                for item in document.relations
            ],
            "lookups": [
                item.model_dump(mode="json")
                for item in document.lookups
            ],
        }
        dedup_policy = {
            **(
                document.dedup.model_dump(mode="json")
                if document.dedup is not None
                else {}
            ),
            "file_task": "fingerprint_rule_graph_scope",
            "relationship": "subject_predicate_object_time_roles_modality",
            "graph_output": "collapse_before_pagination",
        }
    else:
        dedup_policy = {
            "merge_policy": document.merge_policy,
            "file_task": "fingerprint_rule_graph_scope",
        }

    return RuleExecutionPlan(
        adapter=adapter,
        application_mode=str(document.application_mode),
        source_schema=source_schema,
        record_mapping=record_mapping,
        semantic_rules={
            "entity_rule_count": len(document.entity_rules),
            "relation_rule_count": len(document.relation_rules),
            "event_rule_count": len(document.event_rules),
            "structured_pack": compiled.structured_pack is not None,
        },
        dedup_policy=dedup_policy,
        safety_policy=_safety_policy(),
        rule_version=version,
        rule_profile_id=profile_id,
        rule_checksum=checksum,
        rule_format="adapter-v1",
        rule_mode=rule_mode,
    )


def derivation_execution_plan(
    *,
    version: str,
    profile_id: str,
    checksum: str,
    enabled: bool,
    rule_mode: str = "no_agent",
) -> RuleExecutionPlan:
    return RuleExecutionPlan(
        adapter="derivation",
        application_mode="active" if enabled else "inactive",
        source_schema={
            "inputs": ["published_relations", "published_events"],
            "scope": "graph",
        },
        record_mapping={
            "output": "ReportDerivedState",
            "separate_from_extracted_relations": True,
        },
        semantic_rules={"expression_type": "derivation-v1"},
        dedup_policy={
            "state_key": "subject_state_type_input_versions",
            "recalculate_on_withdrawal": True,
        },
        safety_policy={
            **_safety_policy(),
            "max_depth": 32,
            "cycle_protection": True,
            "input_facts_must_be_published": True,
        },
        rule_version=version,
        rule_profile_id=profile_id,
        rule_checksum=checksum,
        rule_format="derivation-v1",
        rule_mode=rule_mode,
    )


def natural_language_execution_plan(
    *,
    version: str,
    profile_id: str,
    checksum: str,
    rule_mode: str = "agent",
) -> RuleExecutionPlan:
    return RuleExecutionPlan(
        adapter="document_text",
        application_mode="model_prompt",
        source_schema={
            "file_types": ["txt", "md", "docx", "pdf", "zip"],
        },
        record_mapping={
            "mention_schema": "mentions",
            "relation_schema": "relations",
            "event_schema": "events",
        },
        semantic_rules={"execution": "agent_model_with_structured_validation"},
        dedup_policy={"file_task": "fingerprint_rule_graph_scope"},
        safety_policy=_safety_policy(),
        rule_version=version,
        rule_profile_id=profile_id,
        rule_checksum=checksum,
        rule_format="natural_language",
        rule_mode=rule_mode,
    )
