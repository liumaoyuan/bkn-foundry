from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


CANONICAL_ENTITY_TYPES = (
    "Person",
    "Organization",
    "Country",
    "Location",
    "Facility",
    "Equipment",
)
ENTITY_TYPES = (
    *CANONICAL_ENTITY_TYPES,
    "Event",
    "Report",
    "Role",
    "Other",
    "unknown",
)
MODALITIES = (
    "actual",
    "planned",
    "possible",
    "reported",
    "denied",
    "negated",
)
SOURCE_STANCES = (
    "own_assessment",
    "reported_by_other",
    "claimed_by_opponent",
    "historical_reference",
    "unconfirmed",
    "denied",
)


class EvidenceSpan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quote: str = Field(min_length=1, max_length=4000)
    char_start: int = Field(ge=0)
    char_end: int = Field(ge=0)
    page_number: int | None = Field(default=None, ge=1)
    paragraph_number: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def validate_span(self) -> EvidenceSpan:
        if self.char_end <= self.char_start:
            raise ValueError("evidence char_end must be greater than char_start")
        return self


class MentionCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mention_id: str = Field(min_length=1, max_length=64)
    surface: str = Field(min_length=1, max_length=500)
    candidate_type: str
    candidate_types: list[str] = Field(default_factory=list)
    attributes: dict[str, Any] = Field(default_factory=dict)
    evidence: EvidenceSpan
    confidence: float = Field(ge=0.0, le=1.0)

    @field_validator("candidate_type")
    @classmethod
    def validate_candidate_type(cls, value: str) -> str:
        if value not in ENTITY_TYPES:
            raise ValueError(f"unsupported candidate_type: {value}")
        return value


class RelationCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    relation_id: str = Field(min_length=1, max_length=64)
    subject_mention_id: str = Field(min_length=1, max_length=64)
    predicate_raw: str = Field(min_length=1, max_length=120)
    object_mention_id: str = Field(min_length=1, max_length=64)
    event_time: dict[str, Any] = Field(default_factory=dict)
    modality: Literal[
        "actual",
        "planned",
        "possible",
        "reported",
        "denied",
        "negated",
    ] = "actual"
    source_stance: Literal[
        "own_assessment",
        "reported_by_other",
        "claimed_by_opponent",
        "historical_reference",
        "unconfirmed",
        "denied",
    ] = "unconfirmed"
    speaker_mention_id: str | None = None
    roles: dict[str, str] = Field(default_factory=dict)
    evidence: EvidenceSpan
    confidence: float = Field(ge=0.0, le=1.0)
    credibility: float = Field(default=0.5, ge=0.0, le=1.0)
    certainty: float = Field(default=0.5, ge=0.0, le=1.0)


class EventCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=64)
    event_type: str = Field(min_length=1, max_length=64)
    title: str = Field(min_length=1, max_length=500)
    time_expression: str = Field(default="", max_length=255)
    location_mention_id: str | None = None
    participant_mention_ids: list[str] = Field(default_factory=list)
    relation_ids: list[str] = Field(default_factory=list)
    attributes: dict[str, Any] = Field(default_factory=dict)
    confidence: float = Field(ge=0.0, le=1.0)


class ExtractionEnvelope(BaseModel):
    """The only shape accepted from a structured model extraction call."""

    model_config = ConfigDict(extra="forbid")

    mentions: list[MentionCandidate] = Field(default_factory=list)
    relations: list[RelationCandidate] = Field(default_factory=list)
    events: list[EventCandidate] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_references(self) -> ExtractionEnvelope:
        mention_ids = {item.mention_id for item in self.mentions}
        if len(mention_ids) != len(self.mentions):
            raise ValueError("mention_id values must be unique")
        relation_ids = {item.relation_id for item in self.relations}
        if len(relation_ids) != len(self.relations):
            raise ValueError("relation_id values must be unique")
        for relation in self.relations:
            if relation.subject_mention_id not in mention_ids:
                raise ValueError("relation subject mention does not exist")
            if relation.object_mention_id not in mention_ids:
                raise ValueError("relation object mention does not exist")
            if (
                relation.subject_mention_id == relation.object_mention_id
                and relation.roles.get("self_relation") != "true"
            ):
                raise ValueError("self relation requires an explicit role")
        for event in self.events:
            if (
                event.location_mention_id
                and event.location_mention_id not in mention_ids
            ):
                raise ValueError("event location mention does not exist")
            if any(item not in mention_ids for item in event.participant_mention_ids):
                raise ValueError("event participant mention does not exist")
            if any(item not in relation_ids for item in event.relation_ids):
                raise ValueError("event relation does not exist")
        return self


class ReportIngestOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(default="", max_length=500)
    graph_id: str = Field(default="default", min_length=1, max_length=32)
    document_key: str = Field(default="", max_length=200)
    target_report_id: str = Field(default="", max_length=32)
    report_type: str = Field(default="report", max_length=64)
    issuer: str = Field(default="", max_length=255)
    receiver: str = Field(default="", max_length=255)
    issued_at: datetime | None = None
    received_at: datetime | None = None
    classification: Literal["public", "internal", "secret", "top_secret"] = "internal"
    security_scope: str = Field(default="default", max_length=64)
    timezone: str = Field(default="Asia/Shanghai", max_length=64)
    extraction_mode: Literal["auto", "rules"] = "auto"
    model_id: str = Field(default="", max_length=200)
    model_name: str = Field(default="", max_length=200)
    model_resolution: Literal[
        "rules",
        "platform_default",
        "caller_override",
    ] = "rules"
    rule_profile_id: str = Field(default="", max_length=32)
    rule_source: Literal["user", "default"] = "default"
    rule_mode: Literal["agent", "no_agent", ""] = ""
    table_type: Literal["shooting_bulletin", "spreadsheet_table", ""] = ""
    rule_version: str = Field(
        default="report-graph-default-rules-v5",
        max_length=160,
    )
    rule_checksum: str = Field(default="", max_length=64)
    rule_format: str = Field(default="default", max_length=64)
    rule_adapter: str = Field(default="", max_length=64)
    rule_application_mode: str = Field(default="", max_length=32)
    rule_fallback_reason: str = Field(default="", max_length=2000)
    model_version: str = Field(default="rules-report-extractor-v7", max_length=120)
    prompt_version: str = Field(default="report-graph-prompt-v1", max_length=120)
    lexicon_version: str = Field(default="report-graph-lexicon-v1", max_length=120)
    ontology_version: str = Field(default="report-graph-ontology-v1", max_length=120)


class AdapterRuleDraftRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rule_profile_id: str = Field(min_length=1, max_length=32)
    adapter: Literal["shooting_bulletin", "annotated_image", "spreadsheet_table"]
    name: str = Field(default="", max_length=120)
    rule_mode: Literal["agent", "no_agent"] = "agent"


class RuleCopyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_mode: Literal["agent", "no_agent"]


class SpreadsheetMappingDraftRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(default="通用军事表格映射规则", max_length=120)
    pattern: Literal[
        "activity_record",
        "entity_list",
        "relation_table",
        "cross_table",
    ] = "activity_record"
    file_types: list[Literal["csv", "xlsx", "xlsm"]] = Field(
        default_factory=lambda: ["csv", "xlsx", "xlsm"],
        min_length=1,
        max_length=3,
    )
    sheets: list[str] = Field(default_factory=list, max_length=100)
    header_row: int = Field(default=1, ge=1, le=10000)
    headers: list[str] = Field(min_length=1, max_length=500)
    mapping: dict[str, Any] = Field(default_factory=dict)


class ReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_type: Literal["entity", "assertion", "event", "time", "publish"]
    target_id: str = Field(min_length=1, max_length=32)
    decision: Literal[
        "approve",
        "reject",
        "publish",
        "withdraw",
        "merge",
        "split",
        "correct_type",
        "correct_direction",
        "correct_time",
        "correct_modality",
    ]
    reason: str = Field(default="", max_length=4000)
    correction: dict[str, Any] = Field(default_factory=dict)


class EventReplacementRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    replacement_event_id: str = Field(min_length=1, max_length=32)
    reason: str = Field(min_length=1, max_length=4000)
    evidence_ids: list[str] = Field(default_factory=list, max_length=200)


class CancelRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = Field(default="", max_length=2000)


class FactRevisionOut(BaseModel):
    id: str
    space_id: str
    graph_id: str
    target_type: str
    target_id: str
    revision_no: int
    supersedes_revision_id: str
    replacement_target_id: str
    status: str
    change_type: str
    changed_fields: list[str]
    valid_from: datetime | None
    valid_to: datetime | None
    occurred_at: datetime | None
    event_id: str | None
    asserted_at: datetime
    superseded_at: datetime | None
    changed_at: datetime
    changed_by: str
    change_reason: str
    evidence_ids: list[str]
    report_version_id: str
    before_snapshot: dict[str, Any]
    after_snapshot: dict[str, Any]


class TemporalQueryOut(BaseModel):
    mode: Literal["snapshot", "interval", "evolution"] = "interval"
    at: datetime | None = None
    start_at: datetime | None = None
    end_at: datetime | None = None
    as_of_system_time: datetime | None = None
    include_history: bool = False
    include_superseded: bool = False
    perspective: Literal["current", "system_historical"] = "current"


class TimelineEntryOut(BaseModel):
    kind: Literal["assertion", "event"]
    temporal_kind: Literal["relation_interval", "event_point", "event_interval"]
    id: str
    title: str
    start: datetime | None
    end: datetime | None
    occurred_at: datetime | None = None
    observed_at: datetime | None = None
    reported_at: datetime | None = None
    processed_at: datetime | None = None
    validity_state: str
    time_precision: str
    status: str
    evidence_ids: list[str] = Field(default_factory=list)
    report_version_id: str = ""
    revision_id: str = ""
    revision_no: int = 1
    change_type: str = ""
    changed_fields: list[str] = Field(default_factory=list)
    asserted_at: datetime | None = None
    superseded_at: datetime | None = None


class TimelineOut(BaseModel):
    query: TemporalQueryOut
    entries: list[TimelineEntryOut]
    total: int
    page: int = 1
    page_size: int = 200
    limit: int = 200
    truncated: bool = False
    window_truncated: bool = False
    next_cursor: str | None = None


class ReviewBatchItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_type: Literal[
        "entity",
        "assertion",
        "event",
        "entity_alignment",
        "event_alignment",
    ]
    target_id: str = Field(min_length=1, max_length=32)
    candidate_id: str = Field(default="", max_length=32)


class ReviewBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[ReviewBatchItem] = Field(min_length=1, max_length=5000)
    decision: Literal["approve", "reject", "publish"]
    reason: str = Field(default="", max_length=4000)


class ReportGraphCollectionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=160)
    description: str = Field(default="", max_length=4000)


class ManualEntityCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_type: str = Field(min_length=1, max_length=32)
    canonical_name: str = Field(min_length=1, max_length=500)
    attributes: dict[str, Any] = Field(default_factory=dict)
    reason: str = Field(default="", max_length=1000)


class ManualEntityUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_type: str | None = Field(default=None, max_length=32)
    canonical_name: str | None = Field(default=None, max_length=500)
    attributes: dict[str, Any] | None = None
    reason: str = Field(default="", max_length=1000)


class ManualAssertionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject_entity_id: str = Field(min_length=1, max_length=32)
    predicate: str = Field(min_length=1, max_length=120)
    object_entity_id: str | None = Field(default=None, max_length=32)
    occurred_at: datetime | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    modality: str = Field(default="actual", max_length=24)
    source_stance: str = Field(default="unconfirmed", max_length=32)
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    reason: str = Field(default="", max_length=1000)


class ManualAssertionUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject_entity_id: str | None = Field(default=None, max_length=32)
    predicate: str | None = Field(default=None, max_length=120)
    object_entity_id: str | None = Field(default=None, max_length=32)
    occurred_at: datetime | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    modality: str | None = Field(default=None, max_length=24)
    source_stance: str | None = Field(default=None, max_length=32)
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    reason: str = Field(default="", max_length=1000)


class ManualAssertionBatchDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    assertion_ids: list[str] = Field(min_length=1, max_length=5000)
    reason: str = Field(default="", max_length=1000)


class EntityMergeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_entity_id: str = Field(min_length=1, max_length=32)
    target_entity_id: str = Field(min_length=1, max_length=32)
    reason: str = Field(default="", max_length=4000)
    redirection_alias: str = Field(default="", max_length=500)


class EntitySplitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_entity_id: str
    mention_ids: list[str] = Field(min_length=1, max_length=500)
    canonical_name: str = Field(min_length=1, max_length=500)
    entity_type: str
    reason: str = Field(default="", max_length=4000)

    @field_validator("entity_type")
    @classmethod
    def validate_entity_type(cls, value: str) -> str:
        if value not in ENTITY_TYPES:
            raise ValueError(f"unsupported entity_type: {value}")
        return value


class EntityAlignmentDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_entity_id: str = Field(min_length=1, max_length=32)
    candidate_entity_id: str = Field(min_length=1, max_length=32)
    decision: Literal["approve", "reject"]
    reason: str = Field(default="", max_length=4000)


class EventAlignmentDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    alignment_id: str = Field(min_length=1, max_length=32)
    decision: Literal["approve", "reject"]
    reason: str = Field(default="", max_length=4000)


class LexiconEntryInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    surface_form: str = Field(min_length=1, max_length=500)
    canonical_meaning: str = Field(min_length=1, max_length=500)
    entity_type: str = "Other"
    aliases: list[str] = Field(default_factory=list)
    abbreviations: list[str] = Field(default_factory=list)
    phonetic_keys: list[str] = Field(default_factory=list)
    scope: str = Field(default="default", max_length=64)
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    examples: list[str] = Field(default_factory=list)
    negative_examples: list[str] = Field(default_factory=list)
    review_status: Literal["approved", "pending", "rejected"] = "approved"

    @field_validator("entity_type")
    @classmethod
    def validate_entity_type(cls, value: str) -> str:
        if value not in ENTITY_TYPES:
            raise ValueError(f"unsupported entity_type: {value}")
        return value


class OutboxProcessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: int = Field(default=100, ge=1, le=1000)
    worker_id: str = Field(default="report-graph-worker", max_length=128)
    max_attempts: int = Field(default=8, ge=1, le=100)


class RebuildRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    projection_version: str = Field(min_length=1, max_length=64)
    activate: bool = True


class ReportExportCreate(BaseModel):
    report_ids: list[str] = Field(default_factory=list, max_length=5000)
    graph_id: str = ""
    version_mode: str = Field(default="current", pattern=r"^(current|selected|all)$")
    version_ids: list[str] = Field(default_factory=list, max_length=5000)
    format: str = Field(
        default="zip",
        pattern=r"^(json|jsonl|xlsx|csv_zip|zip)$",
    )
    issued_after: str = ""
    issued_before: str = ""
    review_status: str = ""
    entity_types: list[str] = Field(default_factory=list, max_length=200)
    relation_types: list[str] = Field(default_factory=list, max_length=200)
    confidence_min: float | None = Field(default=None, ge=0, le=1)
    include_source: bool = True
    include_text: bool = True
    include_evidence: bool = True
    include_review: bool = False


class ReportAclRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject: str = Field(min_length=1, max_length=128)
    can_view: bool = True
    can_review: bool = False
    can_export: bool = False


class HardCaseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    report_id: str | None = None
    target_type: Literal["entity", "assertion", "event", "time", "lexicon"]
    target_id: str = Field(min_length=1, max_length=32)
    reason: str = Field(min_length=1, max_length=4000)
    notes: str = Field(default="", max_length=8000)
    tags: list[str] = Field(default_factory=list, max_length=50)


class TemporalExpressionOut(BaseModel):
    raw_text: str
    normalized_start: datetime | None
    normalized_end: datetime | None
    lower_bound: datetime | None
    upper_bound: datetime | None
    occurred_at: datetime | None
    observed_at: datetime | None
    reported_at: datetime | None
    processed_at: datetime | None
    valid_from: datetime | None
    valid_to: datetime | None
    validity_state: str
    time_precision: str
    granularity: str
    anchor: str
    expression_type: str
    timezone: str
    inferred_by: str
