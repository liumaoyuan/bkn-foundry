from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, validates

from ..dataset_naming import normalize_resource_name
from ..models import Base, UTCDateTime, new_id, utc_now


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        nullable=False,
    )


class VersionRecordMixin:
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    version: Mapped[str] = mapped_column(String(120), nullable=False, unique=True)
    checksum: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", nullable=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSON,
        default=dict,
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class PipelineVersion(Base, VersionRecordMixin):
    __tablename__ = "report_graph_pipeline_version"


class ModelVersion(Base, VersionRecordMixin):
    __tablename__ = "report_graph_model_version"


class PromptVersion(Base, VersionRecordMixin):
    __tablename__ = "report_graph_prompt_version"


class LexiconVersion(Base, VersionRecordMixin):
    __tablename__ = "report_graph_lexicon_version"


class OntologyVersion(Base, VersionRecordMixin):
    __tablename__ = "report_graph_ontology_version"


class ReportGraphCollection(Base, TimestampMixin):
    __tablename__ = "report_graph_collection"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "name_normalized",
            name="uq_report_graph_collection_normalized_name",
        ),
        UniqueConstraint(
            "space_id",
            "name",
            name="uq_report_graph_collection_name",
        ),
        Index(
            "ix_report_graph_collection_space_status",
            "space_id",
            "status",
        ),
        Index(
            "ix_report_graph_collection_space_lifecycle",
            "space_id",
            "lifecycle_status",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    name_normalized: Mapped[str] = mapped_column(
        String(200),
        nullable=False,
        default="",
    )
    description: Mapped[str] = mapped_column(Text, default="")
    status: Mapped[str] = mapped_column(String(24), default="active", index=True)
    lifecycle_status: Mapped[str] = mapped_column(
        String(24),
        default="active",
        index=True,
    )
    current_version_number: Mapped[int] = mapped_column(Integer, default=1)
    is_default: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    deleted_by: Mapped[str] = mapped_column(String(128), default="")
    delete_reason: Mapped[str] = mapped_column(Text, default="")

    @validates("name")
    def _sync_name_normalized(self, _key: str, value: str) -> str:
        name = str(value or "").strip()
        self.name_normalized = normalize_resource_name(name)
        return name


class ReportGraphCollectionVersion(Base):
    __tablename__ = "report_graph_collection_version"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "graph_id",
            "version_number",
            name="uq_report_graph_collection_version",
        ),
        Index(
            "ix_report_graph_collection_version_graph",
            "space_id",
            "graph_id",
            "created_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    operation_type: Mapped[str] = mapped_column(String(32), nullable=False)
    lifecycle_status: Mapped[str] = mapped_column(String(24), nullable=False)
    reason: Mapped[str] = mapped_column(Text, default="")
    actor: Mapped[str] = mapped_column(String(128), default="")
    snapshot_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class Report(Base, TimestampMixin):
    __tablename__ = "report_graph_report"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "file_fingerprint",
            "current_version_id",
            name="uq_report_graph_report_fingerprint_version",
        ),
        Index(
            "ix_report_graph_report_space_status",
            "space_id",
            "parse_status",
        ),
        Index(
            "ix_report_graph_report_space_issued",
            "space_id",
            "issued_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    current_version_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    document_key: Mapped[str] = mapped_column(String(64), default="", index=True)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    report_type: Mapped[str] = mapped_column(String(64), default="report", index=True)
    issuer: Mapped[str] = mapped_column(String(255), default="")
    receiver: Mapped[str] = mapped_column(String(255), default="")
    issued_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    received_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    source_uri: Mapped[str] = mapped_column(Text, default="")
    file_fingerprint: Mapped[str] = mapped_column(String(64), default="", index=True)
    media_type: Mapped[str] = mapped_column(String(120), default="")
    page_count: Mapped[int] = mapped_column(Integer, default=0)
    classification: Mapped[str] = mapped_column(
        String(24),
        default="internal",
        index=True,
    )
    security_scope: Mapped[str] = mapped_column(
        String(64),
        default="default",
        index=True,
    )
    parse_status: Mapped[str] = mapped_column(
        String(24),
        default="pending",
        index=True,
    )
    parse_error: Mapped[str] = mapped_column(Text, default="")
    extraction_model: Mapped[str] = mapped_column(String(120), default="")
    extraction_version: Mapped[str] = mapped_column(String(120), default="")
    prompt_version: Mapped[str] = mapped_column(String(120), default="")
    lexicon_version: Mapped[str] = mapped_column(String(120), default="")
    ontology_version: Mapped[str] = mapped_column(String(120), default="")
    owner_subject: Mapped[str] = mapped_column(String(128), default="", index=True)
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class ReportVersion(Base):
    __tablename__ = "report_graph_report_version"
    __table_args__ = (
        UniqueConstraint(
            "report_id",
            "version_number",
            name="uq_report_graph_version_number",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    version_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    original_name: Mapped[str] = mapped_column(String(255), default="")
    source_uri: Mapped[str] = mapped_column(Text, default="")
    file_fingerprint: Mapped[str] = mapped_column(
        String(64), nullable=False, index=True
    )
    media_type: Mapped[str] = mapped_column(String(120), default="")
    file_size: Mapped[int] = mapped_column(Integer, default=0)
    parser_version: Mapped[str] = mapped_column(String(120), default="report-parser-v1")
    pipeline_version: Mapped[str] = mapped_column(String(120), default="")
    model_version: Mapped[str] = mapped_column(String(120), default="")
    prompt_version: Mapped[str] = mapped_column(String(120), default="")
    lexicon_version: Mapped[str] = mapped_column(String(120), default="")
    ontology_version: Mapped[str] = mapped_column(String(120), default="")
    status: Mapped[str] = mapped_column(String(24), default="active", index=True)
    activated_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    parse_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    parse_warnings: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class ExtractionRun(Base):
    __tablename__ = "report_graph_extraction_run"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "dedupe_key",
            name="uq_report_graph_extraction_dedupe",
        ),
        Index(
            "ix_report_graph_extraction_space_status",
            "space_id",
            "status",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    bulk_batch_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    bulk_item_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        index=True,
    )
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    report_version_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report_version.id"),
        nullable=False,
        index=True,
    )
    pipeline_code: Mapped[str] = mapped_column(
        String(64),
        default="report_graph_standard",
        index=True,
    )
    pipeline_version: Mapped[str] = mapped_column(String(120), default="")
    parser_version: Mapped[str] = mapped_column(String(120), default="report-parser-v1")
    model_version: Mapped[str] = mapped_column(String(120), default="")
    prompt_version: Mapped[str] = mapped_column(String(120), default="")
    lexicon_version: Mapped[str] = mapped_column(String(120), default="")
    ontology_version: Mapped[str] = mapped_column(String(120), default="")
    timezone: Mapped[str] = mapped_column(String(64), default="Asia/Shanghai")
    dedupe_key: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(
        String(24),
        default="queued",
        nullable=False,
        index=True,
    )
    current_stage: Mapped[str] = mapped_column(String(64), default="queued")
    stage_status: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    counts: Mapped[dict[str, int]] = mapped_column(JSON, default=dict)
    warnings: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    error_message: Mapped[str] = mapped_column(Text, default="")
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class ReportChunk(Base):
    __tablename__ = "report_graph_chunk"
    __table_args__ = (
        UniqueConstraint(
            "report_version_id",
            "extraction_run_id",
            "chunk_index",
            name="uq_report_graph_chunk_index",
        ),
        Index(
            "ix_report_graph_chunk_text_hash",
            "text_hash",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    report_version_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report_version.id"),
        nullable=False,
        index=True,
    )
    extraction_run_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_extraction_run.id"),
        nullable=False,
        index=True,
    )
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    page_start: Mapped[int | None] = mapped_column(Integer)
    page_end: Mapped[int | None] = mapped_column(Integer)
    paragraph_start: Mapped[int | None] = mapped_column(Integer)
    paragraph_end: Mapped[int | None] = mapped_column(Integer)
    char_start: Mapped[int] = mapped_column(Integer, nullable=False)
    char_end: Mapped[int] = mapped_column(Integer, nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    text_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    chunk_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSON,
        default=dict,
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class Entity(Base, TimestampMixin):
    __tablename__ = "report_graph_entity"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "graph_id",
            "entity_type",
            "canonical_key",
            name="uq_report_graph_entity_canonical",
        ),
        Index(
            "ix_report_graph_entity_space_status",
            "space_id",
            "status",
        ),
        Index(
            "ix_report_graph_entity_space_type",
            "space_id",
            "entity_type",
        ),
        Index(
            "ix_report_graph_entity_space_manual",
            "space_id",
            "graph_id",
            "is_manual",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    entity_type: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    canonical_name: Mapped[str] = mapped_column(String(500), nullable=False)
    canonical_key: Mapped[str] = mapped_column(String(128), nullable=False)
    attributes_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    is_manual: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    version: Mapped[int] = mapped_column(Integer, default=1)
    redirect_to_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    review_status: Mapped[str] = mapped_column(
        String(24),
        default="pending",
        index=True,
    )
    graph_sync_status: Mapped[str] = mapped_column(
        String(24),
        default="pending",
        index=True,
    )
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class EntityAlias(Base, TimestampMixin):
    __tablename__ = "report_graph_entity_alias"
    __table_args__ = (
        Index(
            "ix_report_graph_alias_space_lookup",
            "space_id",
            "alias",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    alias: Mapped[str] = mapped_column(String(500), nullable=False)
    alias_type: Mapped[str] = mapped_column(String(32), default="name")
    scope: Mapped[str] = mapped_column(String(64), default="default")
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime())
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    confidence: Mapped[float] = mapped_column(Float, default=1.0)
    lexicon_version: Mapped[str] = mapped_column(String(120), default="")
    review_status: Mapped[str] = mapped_column(String(24), default="approved")


class Evidence(Base):
    __tablename__ = "report_graph_evidence"
    __table_args__ = (
        Index(
            "ix_report_graph_evidence_report_chunk",
            "report_id",
            "chunk_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    chunk_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_chunk.id"),
        nullable=False,
        index=True,
    )
    page_number: Mapped[int | None] = mapped_column(Integer)
    paragraph_number: Mapped[int | None] = mapped_column(Integer)
    char_start: Mapped[int] = mapped_column(Integer, nullable=False)
    char_end: Mapped[int] = mapped_column(Integer, nullable=False)
    quote: Mapped[str] = mapped_column(Text, nullable=False)
    extraction_model: Mapped[str] = mapped_column(String(120), default="")
    extraction_version: Mapped[str] = mapped_column(String(120), default="")
    prompt_version: Mapped[str] = mapped_column(String(120), default="")
    lexicon_version: Mapped[str] = mapped_column(String(120), default="")
    ontology_version: Mapped[str] = mapped_column(String(120), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class EntityMention(Base):
    __tablename__ = "report_graph_entity_mention"
    __table_args__ = (
        Index(
            "ix_report_graph_mention_space_entity",
            "space_id",
            "entity_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    report_version_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report_version.id"),
        nullable=False,
        index=True,
    )
    extraction_run_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_extraction_run.id"),
        nullable=False,
        index=True,
    )
    chunk_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_chunk.id"),
        nullable=False,
        index=True,
    )
    surface_form: Mapped[str] = mapped_column(String(500), nullable=False)
    candidate_types: Mapped[list[str]] = mapped_column(JSON, default=list)
    normalized_form: Mapped[str] = mapped_column(String(500), nullable=False)
    attributes_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    alignment_method: Mapped[str] = mapped_column(String(32), default="")
    alignment_confidence: Mapped[float] = mapped_column(Float, default=0.0)
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        nullable=False,
        index=True,
    )
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class EntityMentionEvidence(Base):
    __tablename__ = "report_graph_entity_mention_evidence"

    mention_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity_mention.id"),
        primary_key=True,
    )
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        primary_key=True,
    )


class Predicate(Base, TimestampMixin):
    __tablename__ = "report_graph_predicate"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "canonical_name",
            name="uq_report_graph_predicate_name",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    canonical_name: Mapped[str] = mapped_column(String(120), nullable=False)
    inverse_predicate_id: Mapped[str] = mapped_column(String(32), default="")
    source_type_constraint: Mapped[list[str]] = mapped_column(JSON, default=list)
    target_type_constraint: Mapped[list[str]] = mapped_column(JSON, default=list)
    scope: Mapped[str] = mapped_column(String(64), default="default")
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime())
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    negative_examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    review_status: Mapped[str] = mapped_column(String(24), default="approved")
    version: Mapped[int] = mapped_column(Integer, default=1)


class RelationLexicon(Base, TimestampMixin):
    __tablename__ = "report_graph_relation_lexicon"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "surface_form",
            "scope",
            "version",
            name="uq_report_graph_relation_lexicon_version",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    surface_form: Mapped[str] = mapped_column(String(120), nullable=False)
    canonical_predicate_name: Mapped[str] = mapped_column(
        String(120),
        nullable=False,
    )
    inverse_predicate_id: Mapped[str] = mapped_column(String(32), default="")
    source_type_constraint: Mapped[list[str]] = mapped_column(JSON, default=list)
    target_type_constraint: Mapped[list[str]] = mapped_column(JSON, default=list)
    scope: Mapped[str] = mapped_column(String(64), default="default")
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime())
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    negative_examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    review_status: Mapped[str] = mapped_column(String(24), default="approved")
    version: Mapped[int] = mapped_column(Integer, default=1)


class RelationMention(Base):
    __tablename__ = "report_graph_relation_mention"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    chunk_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_chunk.id"),
        nullable=False,
        index=True,
    )
    subject_mention_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity_mention.id"),
        nullable=False,
        index=True,
    )
    predicate_raw: Mapped[str] = mapped_column(String(120), nullable=False)
    canonical_predicate: Mapped[str] = mapped_column(String(120), default="")
    inverse_applied: Mapped[bool] = mapped_column(Boolean, default=False)
    object_mention_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity_mention.id"),
        nullable=False,
        index=True,
    )
    time_expression: Mapped[str] = mapped_column(String(255), default="")
    modality: Mapped[str] = mapped_column(String(24), default="actual")
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        nullable=False,
        index=True,
    )
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class RelationMentionEvidence(Base):
    __tablename__ = "report_graph_relation_mention_evidence"

    relation_mention_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_relation_mention.id"),
        primary_key=True,
    )
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        primary_key=True,
    )


class ReportEvent(Base, TimestampMixin):
    __tablename__ = "report_graph_event"
    __table_args__ = (
        Index(
            "ix_report_graph_event_space_time",
            "space_id",
            "time_start",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    time_start: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    time_end: Mapped[datetime | None] = mapped_column(UTCDateTime())
    time_granularity: Mapped[str] = mapped_column(String(24), default="unknown")
    location_entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    participant_entity_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    attributes_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    version: Mapped[int] = mapped_column(Integer, default=1)
    revision_no: Mapped[int] = mapped_column(Integer, default=1)
    validity_state: Mapped[str] = mapped_column(
        String(24),
        default="unknown",
        index=True,
    )
    time_precision: Mapped[str] = mapped_column(String(24), default="unknown")
    asserted_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    superseded_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    review_status: Mapped[str] = mapped_column(String(24), default="pending")
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class Assertion(Base, TimestampMixin):
    __tablename__ = "report_graph_assertion"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "graph_id",
            "assertion_key",
            name="uq_report_graph_assertion_key",
        ),
        Index(
            "ix_report_graph_assertion_space_status",
            "space_id",
            "status",
        ),
        Index(
            "ix_report_graph_assertion_space_time",
            "space_id",
            "occurred_at",
        ),
        Index(
            "ix_report_graph_assertion_subject",
            "space_id",
            "subject_entity_id",
        ),
        Index(
            "ix_report_graph_assertion_object",
            "space_id",
            "object_entity_id",
        ),
        Index(
            "ix_report_graph_assertion_fact_key",
            "space_id",
            "graph_id",
            "fact_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    subject_entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    predicate_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_predicate.id"),
        nullable=False,
        index=True,
    )
    object_entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    event_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_event.id"),
        index=True,
    )
    extraction_run_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_extraction_run.id"),
        nullable=False,
        index=True,
    )
    report_version_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report_version.id"),
        nullable=False,
        index=True,
    )
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    occurred_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    observed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    reported_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    processed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    lower_bound: Mapped[datetime | None] = mapped_column(UTCDateTime())
    upper_bound: Mapped[datetime | None] = mapped_column(UTCDateTime())
    time_granularity: Mapped[str] = mapped_column(String(24), default="unknown")
    timezone: Mapped[str] = mapped_column(String(64), default="Asia/Shanghai")
    time_raw_text: Mapped[str] = mapped_column(String(255), default="")
    time_inferred_by: Mapped[str] = mapped_column(String(64), default="")
    modality: Mapped[str] = mapped_column(String(24), default="actual", index=True)
    source_stance: Mapped[str] = mapped_column(
        String(32),
        default="unconfirmed",
        index=True,
    )
    speaker_entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    reported_source: Mapped[str] = mapped_column(String(255), default="")
    certainty: Mapped[float] = mapped_column(Float, default=0.0)
    confidence: Mapped[float] = mapped_column(Float, default=0.0, index=True)
    credibility: Mapped[float] = mapped_column(Float, default=0.0)
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    evidence_count: Mapped[int] = mapped_column(Integer, default=0)
    support_count: Mapped[int] = mapped_column(Integer, default=0)
    contradict_count: Mapped[int] = mapped_column(Integer, default=0)
    assertion_key: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    fact_key: Mapped[str] = mapped_column(
        String(64),
        default="",
        nullable=False,
    )
    relation_role_digest: Mapped[str] = mapped_column(String(64), default="")
    version: Mapped[int] = mapped_column(Integer, default=1)
    revision_no: Mapped[int] = mapped_column(Integer, default=1)
    validity_state: Mapped[str] = mapped_column(
        String(24),
        default="unknown",
        index=True,
    )
    time_precision: Mapped[str] = mapped_column(String(24), default="unknown")
    asserted_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    superseded_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    graph_sync_status: Mapped[str] = mapped_column(
        String(24),
        default="pending",
        index=True,
    )
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class AssertionRole(Base):
    __tablename__ = "report_graph_assertion_role"
    __table_args__ = (
        UniqueConstraint(
            "assertion_id",
            "role_name",
            "entity_id",
            name="uq_report_graph_assertion_role",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    assertion_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_assertion.id"),
        nullable=False,
        index=True,
    )
    role_name: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    value: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class AssertionEvidence(Base):
    __tablename__ = "report_graph_assertion_evidence"

    assertion_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_assertion.id"),
        primary_key=True,
    )
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        primary_key=True,
    )


class AssertionRelationMention(Base):
    __tablename__ = "report_graph_assertion_relation_mention"

    assertion_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_assertion.id"),
        primary_key=True,
    )
    relation_mention_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_relation_mention.id"),
        primary_key=True,
    )


class ReviewDecision(Base):
    __tablename__ = "report_graph_review_decision"
    __table_args__ = (
        Index(
            "ix_report_graph_review_target",
            "space_id",
            "target_type",
            "target_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    decision: Mapped[str] = mapped_column(String(48), nullable=False)
    previous_status: Mapped[str] = mapped_column(String(24), default="")
    new_status: Mapped[str] = mapped_column(String(24), default="")
    reason: Mapped[str] = mapped_column(Text, default="")
    reviewer: Mapped[str] = mapped_column(String(128), default="")
    reviewed_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class FactRevision(Base):
    """Immutable version chain for an assertion or event business identity."""

    __tablename__ = "report_graph_fact_revision"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "target_type",
            "target_id",
            "revision_no",
            name="uq_report_graph_fact_revision_number",
        ),
        Index(
            "ix_report_graph_fact_revision_target",
            "space_id",
            "target_type",
            "target_id",
            "asserted_at",
        ),
        Index(
            "ix_report_graph_fact_revision_asserted",
            "space_id",
            "asserted_at",
            "superseded_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    target_type: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    target_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    revision_no: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    supersedes_revision_id: Mapped[str] = mapped_column(
        String(32),
        default="",
        index=True,
    )
    replacement_target_id: Mapped[str] = mapped_column(
        String(32),
        default="",
        index=True,
    )
    status: Mapped[str] = mapped_column(String(24), default="candidate", index=True)
    change_type: Mapped[str] = mapped_column(
        String(48),
        default="initial",
        index=True,
    )
    changed_fields: Mapped[list[str]] = mapped_column(JSON, default=list)
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime())
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    occurred_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    event_id: Mapped[str | None] = mapped_column(String(32), index=True)
    asserted_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    superseded_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    changed_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    changed_by: Mapped[str] = mapped_column(String(128), default="")
    change_reason: Mapped[str] = mapped_column(Text, default="")
    evidence_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    report_version_id: Mapped[str] = mapped_column(
        String(32),
        default="",
        index=True,
    )
    before_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class EventAlignment(Base):
    __tablename__ = "report_graph_event_alignment"
    __table_args__ = (
        UniqueConstraint(
            "source_event_id",
            "target_event_id",
            name="uq_report_graph_event_alignment",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    source_event_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_event.id"),
        nullable=False,
        index=True,
    )
    target_event_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_event.id"),
        nullable=False,
        index=True,
    )
    same_event: Mapped[bool] = mapped_column(Boolean, default=False)
    method: Mapped[str] = mapped_column(String(48), default="rules")
    score: Mapped[float] = mapped_column(Float, default=0.0)
    rationale: Mapped[str] = mapped_column(Text, default="")
    model_reason: Mapped[str] = mapped_column(Text, default="")
    review_status: Mapped[str] = mapped_column(String(24), default="pending")
    version: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class EventAlignmentEvidence(Base):
    __tablename__ = "report_graph_event_alignment_evidence"

    alignment_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_event_alignment.id"),
        primary_key=True,
    )
    evidence_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_evidence.id"),
        primary_key=True,
    )


class EntityResolutionCandidate(Base):
    __tablename__ = "report_graph_entity_resolution_candidate"
    __table_args__ = (
        Index(
            "ix_report_graph_resolution_candidate_source",
            "space_id",
            "source_entity_id",
            "rank",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    source_entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    candidate_entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    rank: Mapped[int] = mapped_column(Integer, default=1)
    recall_source: Mapped[str] = mapped_column(String(64), default="exact")
    rule_score: Mapped[float] = mapped_column(Float, default=0.0)
    lexical_score: Mapped[float] = mapped_column(Float, default=0.0)
    bm25_score: Mapped[float] = mapped_column(Float, default=0.0)
    vector_score: Mapped[float] = mapped_column(Float, default=0.0)
    model_score: Mapped[float] = mapped_column(Float, default=0.0)
    total_score: Mapped[float] = mapped_column(Float, default=0.0)
    evidence_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class EntityResolutionDecision(Base):
    __tablename__ = "report_graph_entity_resolution_decision"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    source_entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    selected_entity_id: Mapped[str | None] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        index=True,
    )
    decision: Mapped[str] = mapped_column(String(32), nullable=False)
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    automatic: Mapped[bool] = mapped_column(Boolean, default=False)
    threshold_high: Mapped[float] = mapped_column(Float, default=0.92)
    threshold_medium: Mapped[float] = mapped_column(Float, default=0.72)
    rationale: Mapped[str] = mapped_column(Text, default="")
    model_reason: Mapped[str] = mapped_column(Text, default="")
    reviewer: Mapped[str] = mapped_column(String(128), default="")
    review_status: Mapped[str] = mapped_column(String(24), default="pending")
    version: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class EntityMergeHistory(Base):
    __tablename__ = "report_graph_entity_merge_history"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    source_entity_id: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True
    )
    target_entity_id: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True
    )
    reason: Mapped[str] = mapped_column(Text, default="")
    operator: Mapped[str] = mapped_column(String(128), default="")
    affected_relation_count: Mapped[int] = mapped_column(Integer, default=0)
    before_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class EntitySplitHistory(Base):
    __tablename__ = "report_graph_entity_split_history"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    source_entity_id: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True
    )
    new_entity_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    mention_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    reason: Mapped[str] = mapped_column(Text, default="")
    operator: Mapped[str] = mapped_column(String(128), default="")
    affected_relation_count: Mapped[int] = mapped_column(Integer, default=0)
    before_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after_snapshot: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class GraphOutbox(Base):
    __tablename__ = "report_graph_outbox"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "projection_version",
            "aggregate_type",
            "aggregate_id",
            "version",
            name="uq_report_graph_outbox_version",
        ),
        Index(
            "ix_report_graph_outbox_due",
            "status",
            "next_retry_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    projection_version: Mapped[str] = mapped_column(
        String(64),
        default="live",
        nullable=False,
        index=True,
    )
    aggregate_type: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    operation: Mapped[str] = mapped_column(String(24), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="pending", index=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    next_retry_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    locked_by: Mapped[str] = mapped_column(String(128), default="")
    locked_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    last_error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    processed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())


class GraphSyncState(Base):
    __tablename__ = "report_graph_sync_state"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "projection_version",
            "aggregate_type",
            "aggregate_id",
            name="uq_report_graph_sync_aggregate",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    projection_version: Mapped[str] = mapped_column(
        String(64),
        default="live",
        nullable=False,
        index=True,
    )
    aggregate_type: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    synced_version: Mapped[int] = mapped_column(Integer, default=0)
    payload_hash: Mapped[str] = mapped_column(String(64), default="")
    status: Mapped[str] = mapped_column(String(24), default="pending", index=True)
    last_error: Mapped[str] = mapped_column(Text, default="")
    synced_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        nullable=False,
    )


class GraphDeadLetter(Base):
    __tablename__ = "report_graph_dead_letter"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    projection_version: Mapped[str] = mapped_column(
        String(64),
        default="live",
        nullable=False,
        index=True,
    )
    outbox_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_outbox.id"),
        nullable=False,
        unique=True,
    )
    aggregate_type: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error: Mapped[str] = mapped_column(Text, default="")
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    replayed: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    replayed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())


class GraphProjectionVersion(Base):
    __tablename__ = "report_graph_projection_version"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "graph_id",
            "version",
            name="uq_report_graph_projection_space_graph_version",
        ),
        UniqueConstraint(
            "space_id",
            "storage_version",
            name="uq_report_graph_projection_storage_version",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    version: Mapped[str] = mapped_column(String(64), nullable=False)
    storage_version: Mapped[str] = mapped_column(
        String(64),
        default=lambda: f"pv-{new_id()[:16]}",
        nullable=False,
        index=True,
    )
    resource_id: Mapped[str] = mapped_column(
        String(160),
        default="",
        nullable=False,
        index=True,
    )
    status: Mapped[str] = mapped_column(String(24), default="building", index=True)
    summary: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )
    activated_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())


class GraphProjectionSyncHistory(Base):
    __tablename__ = "report_graph_projection_sync_history"
    __table_args__ = (
        Index(
            "ix_report_graph_projection_sync_history_graph",
            "space_id",
            "graph_id",
            "created_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    projection_version: Mapped[str] = mapped_column(String(64), default="live")
    trigger: Mapped[str] = mapped_column(String(64), default="manual")
    batch_key: Mapped[str] = mapped_column(String(128), default="", index=True)
    run_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(24), default="running", index=True)
    processed: Mapped[int] = mapped_column(Integer, default=0)
    succeeded: Mapped[int] = mapped_column(Integer, default=0)
    skipped: Mapped[int] = mapped_column(Integer, default=0)
    failed: Mapped[int] = mapped_column(Integer, default=0)
    dead_lettered: Mapped[int] = mapped_column(Integer, default=0)
    deferred: Mapped[int] = mapped_column(Integer, default=0)
    reason: Mapped[str] = mapped_column(String(160), default="")
    error_message: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        nullable=False,
    )


class ReportExportTask(Base):
    __tablename__ = "report_graph_export_task"
    __table_args__ = (
        Index(
            "ix_report_graph_export_space_status",
            "space_id",
            "status",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(
        String(32),
        default="default",
        nullable=False,
        index=True,
    )
    report_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    version_mode: Mapped[str] = mapped_column(String(24), default="current")
    version_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    export_format: Mapped[str] = mapped_column(String(24), default="zip")
    options: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    filters: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="queued", index=True)
    progress: Mapped[int] = mapped_column(Integer, default=0)
    report_count: Mapped[int] = mapped_column(Integer, default=0)
    exported_report_count: Mapped[int] = mapped_column(Integer, default=0)
    file_name: Mapped[str] = mapped_column(String(255), default="")
    file_path: Mapped[str] = mapped_column(Text, default="")
    file_size: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[str] = mapped_column(Text, default="")
    cancel_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class TermLexicon(Base, TimestampMixin):
    __tablename__ = "report_graph_term_lexicon"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "surface_form",
            "scope",
            "version",
            name="uq_report_graph_term_version",
        ),
        Index(
            "ix_report_graph_term_lookup",
            "space_id",
            "surface_form",
            "scope",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    surface_form: Mapped[str] = mapped_column(String(500), nullable=False)
    canonical_meaning: Mapped[str] = mapped_column(String(500), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(32), default="Other")
    aliases: Mapped[list[str]] = mapped_column(JSON, default=list)
    abbreviations: Mapped[list[str]] = mapped_column(JSON, default=list)
    phonetic_keys: Mapped[list[str]] = mapped_column(JSON, default=list)
    scope: Mapped[str] = mapped_column(String(64), default="default")
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime())
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    confidence: Mapped[float] = mapped_column(Float, default=1.0)
    examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    negative_examples: Mapped[list[str]] = mapped_column(JSON, default=list)
    review_status: Mapped[str] = mapped_column(String(24), default="approved")
    version: Mapped[int] = mapped_column(Integer, default=1)


class ExtractionRuleProfile(Base, TimestampMixin):
    __tablename__ = "report_graph_rule_profile"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "checksum",
            name="uq_report_graph_rule_profile_checksum",
        ),
        Index(
            "ix_report_graph_rule_profile_space_active",
            "space_id",
            "active",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_name: Mapped[str] = mapped_column(String(255), default="")
    media_type: Mapped[str] = mapped_column(String(120), default="text/markdown")
    checksum: Mapped[str] = mapped_column(String(64), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    version: Mapped[int] = mapped_column(Integer, default=1)
    active: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    priority: Mapped[int] = mapped_column(Integer, default=100)
    created_by: Mapped[str] = mapped_column(String(128), default="", index=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class ReportAcl(Base):
    __tablename__ = "report_graph_acl"
    __table_args__ = (
        UniqueConstraint(
            "report_id",
            "subject",
            name="uq_report_graph_acl_subject",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_report.id"),
        nullable=False,
        index=True,
    )
    subject: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    can_view: Mapped[bool] = mapped_column(Boolean, default=True)
    can_review: Mapped[bool] = mapped_column(Boolean, default=False)
    can_export: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )


class AuditLog(Base):
    __tablename__ = "report_graph_audit_log"
    __table_args__ = (
        Index(
            "ix_report_graph_audit_space_action",
            "space_id",
            "action",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    actor: Mapped[str] = mapped_column(String(128), default="system", index=True)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    target_type: Mapped[str] = mapped_column(String(32), default="")
    target_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    detail: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    trace_id: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )


class HardCase(Base):
    __tablename__ = "report_graph_hard_case"
    __table_args__ = (
        Index(
            "ix_report_graph_hard_case_space_status",
            "space_id",
            "status",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    report_id: Mapped[str | None] = mapped_column(String(32), index=True)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    reason: Mapped[str] = mapped_column(Text, default="")
    notes: Mapped[str] = mapped_column(Text, default="")
    tags: Mapped[list[str]] = mapped_column(JSON, default=list)
    status: Mapped[str] = mapped_column(String(24), default="open", index=True)
    created_by: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    resolved_at: Mapped[datetime | None] = mapped_column(UTCDateTime())


class ReportDerivedState(Base, TimestampMixin):
    __tablename__ = "report_graph_derived_state"
    __table_args__ = (
        UniqueConstraint(
            "space_id",
            "graph_id",
            "derivation_key",
            name="uq_report_graph_derived_state_key",
        ),
        Index(
            "ix_report_graph_derived_state_graph_status",
            "space_id",
            "graph_id",
            "status",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    space_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    graph_id: Mapped[str] = mapped_column(String(32), default="default", nullable=False, index=True)
    subject_entity_id: Mapped[str] = mapped_column(
        ForeignKey("report_graph_entity.id"),
        nullable=False,
        index=True,
    )
    state_type: Mapped[str] = mapped_column(String(120), nullable=False)
    title: Mapped[str] = mapped_column(String(240), nullable=False)
    derivation_key: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="inferred", index=True)
    review_status: Mapped[str] = mapped_column(String(24), default="pending")
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    valid_from: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    valid_to: Mapped[datetime | None] = mapped_column(UTCDateTime())
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    rule_profile_id: Mapped[str] = mapped_column(String(32), default="", index=True)
    rule_version: Mapped[str] = mapped_column(String(120), default="")
    rule_checksum: Mapped[str] = mapped_column(String(64), default="")
    input_fact_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    input_fact_versions: Mapped[dict[str, int]] = mapped_column(JSON, default=dict)
    evidence_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    explanation: Mapped[str] = mapped_column(Text, default="")
    calculated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
        index=True,
    )
    deleted_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


REPORT_GRAPH_TABLE_NAMES = frozenset(
    table.name
    for table in Base.metadata.tables.values()
    if table.name.startswith("report_graph_")
)


from .. import models as _space_models  # noqa: E402

if hasattr(_space_models, "refresh_space_table_sets"):
    _space_models.refresh_space_table_sets()
