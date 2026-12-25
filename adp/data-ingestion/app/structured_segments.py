# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
import time
from typing import Any, BinaryIO, Callable, Iterator

from .cleaning import (
    CleaningResult,
    clean_records,
    cleaning_rule_version,
)
from .structured_ingestion import (
    StructuredParseError,
    StructuredParseStats,
    StructuredSchemaAccumulator,
    build_structured_metadata,
    stream_structured_file,
)
from .structured_profile import StructuredParseProfileSpec


@dataclass(frozen=True)
class StructuredSegmentBundle:
    work_dir: Path
    segments: tuple[Path, ...]
    row_count: int
    metadata: dict[str, Any]
    profile_config: dict[str, Any]
    profile_checksum: str


@dataclass(frozen=True)
class StructuredCleaningOutput:
    result: CleaningResult
    segments: tuple[Path, ...]


def _safe_work_dir(work_dir: str | Path, parent: str | Path | None = None) -> Path:
    resolved = Path(work_dir).expanduser().resolve()
    if parent is not None:
        resolved_parent = Path(parent).expanduser().resolve()
        if not resolved.is_relative_to(resolved_parent):
            raise ValueError("结构化分段目录超出允许范围")
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


def _write_manifest(work_dir: Path, payload: dict[str, Any]) -> None:
    temporary = work_dir / ".manifest.json.tmp"
    final = work_dir / "manifest.json"
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    temporary.replace(final)


def _load_bundle_from_manifest(
    work_dir: Path,
    *,
    profile_config: dict[str, Any],
    profile_checksum: str,
) -> StructuredSegmentBundle | None:
    manifest_path = work_dir / "manifest.json"
    if not manifest_path.is_file():
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if (
        manifest.get("profile_checksum") != profile_checksum
        or manifest.get("profile_config") != profile_config
    ):
        return None
    segments = tuple(
        work_dir / str(name)
        for name in manifest.get("segments") or []
    )
    if not segments or any(not path.is_file() for path in segments):
        return None
    return StructuredSegmentBundle(
        work_dir=work_dir,
        segments=segments,
        row_count=int(manifest.get("row_count") or 0),
        metadata=dict(manifest.get("metadata") or {}),
        profile_config=dict(manifest.get("profile_config") or {}),
        profile_checksum=str(manifest.get("profile_checksum") or ""),
    )


def stage_structured_file(
    filename: str,
    source: bytes | Path | str | BinaryIO,
    *,
    profile: StructuredParseProfileSpec | dict[str, Any],
    source_context: dict[str, Any] | None = None,
    work_dir: str | Path,
    allowed_parent: str | Path | None = None,
    segment_rows: int = 2_000,
    segment_bytes: int = 8 * 1024 * 1024,
    cancel_check: Callable[[], None] | None = None,
) -> StructuredSegmentBundle:
    """Parse once into bounded normalized segments and a complete schema."""

    raw_profile = (
        profile.to_dict()
        if isinstance(profile, StructuredParseProfileSpec)
        else dict(profile or {})
    )
    if raw_profile.get("config") is not None:
        raw_profile = dict(raw_profile.get("config") or {})
    spec = StructuredParseProfileSpec.from_value(raw_profile)
    checksum = spec.checksum or spec.compute_checksum()
    normalized_profile = spec.to_dict()
    target_dir = _safe_work_dir(work_dir, allowed_parent)
    reused = _load_bundle_from_manifest(
        target_dir,
        profile_config=normalized_profile,
        profile_checksum=checksum,
    )
    if reused is not None:
        return reused

    for stale in target_dir.glob("raw-*.jsonl"):
        stale.unlink(missing_ok=True)
    cleaned_dir = target_dir / "cleaned"
    if cleaned_dir.is_dir():
        shutil.rmtree(cleaned_dir)

    stats = StructuredParseStats()
    schema = StructuredSchemaAccumulator(spec)
    segments: list[Path] = []
    handle = None
    segment_index = 0
    segment_count = 0
    segment_size = 0
    total_rows = 0
    total_staged_bytes = 0
    max_segment_rows = max(1, int(segment_rows or 2_000))
    max_segment_bytes = max(64 * 1024, int(segment_bytes or 8 * 1024 * 1024))

    def open_segment() -> tuple[int, Path, Any]:
        nonlocal segment_index
        segment_index += 1
        path = target_dir / f"raw-{segment_index:06d}.jsonl"
        return segment_index, path, path.open("w", encoding="utf-8", newline="\n")

    try:
        for row, location in stream_structured_file(
            filename,
            source,
            profile=spec,
            source_context=source_context,
            stats=stats,
            schema=schema,
            cancel_check=cancel_check,
        ):
            encoded = json.dumps(
                {
                    "row": row,
                    "location": location,
                },
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            )
            projected_size = len(encoded.encode("utf-8")) + 1
            if total_staged_bytes + projected_size > spec.max_staged_bytes:
                raise StructuredParseError(
                    "结构化中间结果超过 Profile 上限 "
                    f"{spec.max_staged_bytes} 字节"
                )
            if (
                handle is None
                or segment_count >= max_segment_rows
                or (
                    segment_size > 0
                    and segment_size + projected_size > max_segment_bytes
                )
            ):
                if handle is not None:
                    handle.close()
                segment_count = 0
                segment_size = 0
                _, path, handle = open_segment()
                segments.append(path)
            handle.write(encoded)
            handle.write("\n")
            segment_count += 1
            segment_size += projected_size
            total_staged_bytes += projected_size
            total_rows += 1
        if handle is not None:
            handle.close()
            handle = None
    finally:
        if handle is not None:
            handle.close()
    if total_rows == 0 and stats.rejected_count > 0:
        raise StructuredParseError(
            "所有结构化记录均未通过解析与归一化校验："
            + json.dumps(
                stats.rejected_rows[:5],
                ensure_ascii=False,
                default=str,
            )
        )
    tsv_meta = dict(stats.context.pop("__tsv_metadata", {}) or {})
    metadata = build_structured_metadata(
        stats=stats,
        schema=schema,
        tsv_meta=tsv_meta,
        profile=spec,
    )
    metadata["row_count"] = total_rows
    metadata["segment_count"] = len(segments)
    metadata["flatten_arrays"] = bool(
        (source_context or {}).get("flatten_arrays")
    )
    manifest = {
        "version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "profile_checksum": checksum,
        "profile_config": normalized_profile,
        "row_count": total_rows,
        "segments": [path.name for path in segments],
        "metadata": metadata,
    }
    _write_manifest(target_dir, manifest)
    return StructuredSegmentBundle(
        work_dir=target_dir,
        segments=tuple(segments),
        row_count=total_rows,
        metadata=metadata,
        profile_config=normalized_profile,
        profile_checksum=checksum,
    )


def iter_raw_segments(segments: tuple[Path, ...]) -> Iterator[dict[str, Any]]:
    for path in segments:
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                item = json.loads(line)
                if isinstance(item, dict) and isinstance(item.get("row"), dict):
                    yield item


def sample_segment_rows(
    segments: tuple[Path, ...],
    *,
    limit: int = 2_000,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in iter_raw_segments(segments):
        rows.append(dict(item["row"]))
        if len(rows) >= limit:
            break
    return rows


def _aggregate_cleaning_result(
    *,
    results: list[CleaningResult],
    config: dict[str, Any],
) -> CleaningResult:
    rejected_rows: list[dict[str, Any]] = []
    change_samples: list[dict[str, Any]] = []
    rule_impacts: dict[str, int] = {}
    stats: dict[str, Any] = {
        "input_rows": 0,
        "output_rows": 0,
        "changed_fields": 0,
        "warning_count": 0,
        "rejected_count": 0,
        "skipped_empty_rows": 0,
        "duplicate_rows": 0,
        "null_field_count": 0,
        "type_conversion_count": 0,
        "unique_key_count": 0,
        "rule_impacts": rule_impacts,
        "rule_version": cleaning_rule_version(config),
        "rejected_truncated": False,
    }
    for result in results:
        for key in (
            "input_rows",
            "output_rows",
            "changed_fields",
            "warning_count",
            "rejected_count",
            "skipped_empty_rows",
            "duplicate_rows",
            "null_field_count",
            "type_conversion_count",
        ):
            stats[key] += int(result.stats.get(key) or 0)
        stats["unique_key_count"] = max(
            int(stats["unique_key_count"]),
            int(result.stats.get("unique_key_count") or 0),
        )
        stats["rejected_truncated"] = bool(
            stats["rejected_truncated"]
            or result.stats.get("rejected_truncated")
        )
        for key, value in (result.stats.get("rule_impacts") or {}).items():
            rule_impacts[str(key)] = (
                int(rule_impacts.get(str(key)) or 0) + int(value or 0)
            )
        if len(rejected_rows) < 200:
            rejected_rows.extend(
                result.rejected_rows[: 200 - len(rejected_rows)]
            )
        if len(change_samples) < 20:
            change_samples.extend(
                result.change_samples[: 20 - len(change_samples)]
            )
    return CleaningResult(
        rows=[],
        raw_rows=[],
        rejected_rows=rejected_rows,
        change_samples=change_samples,
        stats=stats,
        config=dict(config),
        rule_version=str(stats["rule_version"]),
    )


def _set_missing_nested(record: dict[str, Any], path: str, value: Any) -> None:
    parts = [item for item in str(path or "").split(".") if item]
    if not parts:
        return
    current: dict[str, Any] = record
    for part in parts[:-1]:
        child = current.get(part)
        if not isinstance(child, dict):
            if child is not None:
                return
            child = {}
            current[part] = child
        current = child
    current.setdefault(parts[-1], value)


def _fill_collection_item_defaults(
    row: dict[str, Any],
    field_schema: list[dict[str, Any]],
) -> None:
    for field in field_schema:
        item_schema = field.get("array_item_schema")
        name = str(field.get("name") or "")
        if not name or not isinstance(item_schema, list):
            continue
        value = row.get(name)
        if not isinstance(value, list):
            continue
        item_names = [
            str(item.get("name") or "")
            for item in item_schema
            if isinstance(item, dict)
            and str(item.get("name") or "")
            and str(item.get("name") or "") != "_value"
        ]
        if not item_names:
            continue
        for element in value:
            if not isinstance(element, dict):
                continue
            for item_name in item_names:
                _set_missing_nested(element, item_name, None)


def clean_structured_segments(
    bundle: StructuredSegmentBundle,
    *,
    config: dict[str, Any],
    reference_values: dict[str, set[str]] | None = None,
    reference_rows: list[dict[str, Any]] | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> StructuredCleaningOutput:
    """Clean bounded segments independently and persist aligned payload/raw pairs."""

    cleaned_dir = bundle.work_dir / "cleaned"
    cleaned_dir.mkdir(parents=True, exist_ok=True)
    cleaned_segments: list[Path] = []
    cleaning_results: list[CleaningResult] = []
    field_schema = list(bundle.metadata.get("field_schema") or [])
    for index, raw_segment in enumerate(bundle.segments, start=1):
        if cancel_check is not None:
            cancel_check()
        rows: list[dict[str, Any]] = []
        locations: list[dict[str, Any]] = []
        with raw_segment.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                item = json.loads(line)
                row = item.get("row") if isinstance(item, dict) else None
                if isinstance(row, dict):
                    _fill_collection_item_defaults(row, field_schema)
                    rows.append(row)
                    locations.append(
                        item.get("location")
                        if isinstance(item.get("location"), dict)
                        else {}
                    )
        result = clean_records(
            rows,
            config=config,
            raw_rows=rows,
            reference_values=reference_values,
            reference_rows=reference_rows,
        )
        for rejected in result.rejected_rows:
            position = int(rejected.get("row_number") or 0) - 1
            if 0 <= position < len(locations):
                location = locations[position]
                rejected["source_location"] = dict(location)
                if location.get("row_number") is not None:
                    rejected["source_row_number"] = location["row_number"]
        for sample in result.change_samples:
            position = int(sample.get("row_number") or 0) - 1
            if 0 <= position < len(locations):
                sample["source_location"] = dict(locations[position])
        cleaned_segments.append(cleaned_dir / f"clean-{index:06d}.jsonl")
        with (cleaned_dir / f"clean-{index:06d}.jsonl").open(
            "w",
            encoding="utf-8",
            newline="\n",
        ) as handle:
            for position, cleaned_row in enumerate(result.rows):
                raw_row = (
                    result.raw_rows[position]
                    if position < len(result.raw_rows)
                    else {}
                )
                handle.write(
                    json.dumps(
                        {
                            "payload": cleaned_row,
                            "raw": raw_row,
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                        default=str,
                    )
                )
                handle.write("\n")
        cleaning_results.append(result)
    return StructuredCleaningOutput(
        result=_aggregate_cleaning_result(
            results=cleaning_results,
            config=config,
        ),
        segments=tuple(cleaned_segments),
    )


def iter_cleaned_segment_pairs(
    segments: tuple[Path, ...],
    *,
    start_segment: int = 0,
) -> Iterator[tuple[int, dict[str, Any], dict[str, Any]]]:
    for segment_index, path in enumerate(segments):
        if segment_index < max(0, start_segment):
            continue
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                item = json.loads(line)
                if not isinstance(item, dict):
                    continue
                payload = item.get("payload")
                raw = item.get("raw")
                if isinstance(payload, dict):
                    yield (
                        segment_index,
                        payload,
                        raw if isinstance(raw, dict) else payload,
                    )


def cleanup_structured_work_dir(
    work_dir: str | Path,
    *,
    allowed_parent: str | Path | None = None,
) -> None:
    resolved = Path(work_dir).expanduser().resolve()
    if allowed_parent is not None:
        parent = Path(allowed_parent).expanduser().resolve()
        if not resolved.is_relative_to(parent):
            return
    if resolved.is_dir():
        shutil.rmtree(resolved, ignore_errors=True)


def cleanup_stale_structured_work(
    root: str | Path,
    *,
    max_age_seconds: float,
) -> int:
    base = Path(root).expanduser().resolve()
    if not base.is_dir():
        return 0
    cutoff = time.time() - max(0.0, float(max_age_seconds))
    removed = 0
    for child in base.iterdir():
        if not child.is_dir():
            continue
        try:
            modified = child.stat().st_mtime
        except OSError:
            continue
        if modified >= cutoff:
            continue
        resolved = child.resolve()
        if not resolved.is_relative_to(base):
            continue
        shutil.rmtree(resolved, ignore_errors=True)
        removed += 1
    return removed

