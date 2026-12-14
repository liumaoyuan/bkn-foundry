# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import csv
import io
import json
import math
import os
import re
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time
from hashlib import sha256
from pathlib import Path
from typing import Any

from ..homogeneous_zip import HomogeneousZipArchive, expand_homogeneous_zip
from .document import ReportChunkData, TextBlock
from .extractor import (
    ExtractionBundle,
    ExtractionEvent,
    ExtractionEvidence,
    ExtractionMention,
    ExtractionRelation,
)

DETERMINISTIC_PARSER_VERSION = "deterministic-adapter-v6"
DEFAULT_TIMEZONE = "Asia/Shanghai"
MAX_DETERMINISTIC_EVENTS = max(
    1,
    min(100_000, int(os.getenv("REPORT_GRAPH_MAX_DETERMINISTIC_EVENTS", "50000"))),
)
HULL_NUMBER_PATTERN = re.compile(
    r"\b("
    r"D-\d{3,4}|"
    r"F-(?:9\d{2,3}|1[12]\d{2,3})|"
    r"P-\d{3,4}|"
    r"M-\d{3,4}|"
    r"L-\d{3,4}|"
    r"S-\d{3,4}|"
    r"A-\d{3,4}"
    r")\b",
    re.IGNORECASE,
)
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff"}
EXCLUDED_SHOOTING_FILES = {
    "02_合并总表.csv",
    "03_文件清单.csv",
    "04_射击公告总表.xlsx",
}


@dataclass(frozen=True)
class MentionSpec:
    key: str
    surface: str
    entity_type: str
    offset: int
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RelationSpec:
    subject_key: str
    predicate_raw: str
    object_key: str
    offset: int
    time_expression: str
    confidence: float = 0.98


@dataclass(frozen=True)
class DeterministicRecord:
    record_id: str
    sentence: str
    char_start: int
    event_type: str
    title: str
    time_expression: str
    location_key: str | None
    participant_keys: tuple[str, ...]
    mentions: tuple[MentionSpec, ...]
    relations: tuple[RelationSpec, ...]
    attributes: dict[str, Any]


@dataclass(frozen=True)
class DeterministicParseResult:
    records: list[DeterministicRecord]
    text: str
    blocks: list[TextBlock]
    metadata: dict[str, Any]
    warnings: list[dict[str, Any]]
    media_type: str
    page_count: int = 1


def _clean(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()


def _aggregate_warnings(
    warnings: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for warning in warnings:
        key = (
            str(warning.get("code") or ""),
            str(warning.get("file") or ""),
        )
        grouped.setdefault(key, []).append(warning)
    aggregated: list[dict[str, Any]] = []
    for items in grouped.values():
        if len(items) == 1:
            aggregated.append(items[0])
            continue
        first = dict(items[0])
        first["count"] = len(items)
        first["message"] = (
            f"{first.get('message') or first['code']}（共 {len(items)} 条）"
        )
        first["examples"] = [
            {
                "row": item.get("row"),
                "message": item.get("message"),
            }
            for item in items[:5]
        ]
        aggregated.append(first)
    return aggregated


def _normalized_header(value: str) -> str:
    return re.sub(r"[\s_\-]+", "", value).casefold()


HEADER_ALIASES = {
    "announce": {
        "announce",
        "announcetitle",
        "公告名称",
        "公告标题",
        "通报单位",
    },
    "announce_no": {"announceno", "公告编号", "公告号", "通报编号"},
    "unit": {"unit", "单位", "发布单位", "發布單位", "發佈單位"},
    "date": {"date", "日期"},
    "start": {"start", "开始", "开始时间"},
    "end": {"end", "结束", "结束时间"},
    "start_date": {"startdate", "开始日期", "開始日期", "起始日期"},
    "end_date": {"enddate", "结束日期", "結束日期", "终止日期"},
    "cause": {"cause", "碍航原因", "礙航原因", "事由"},
    "category": {"category", "碍航类别", "礙航類別", "类别", "類別"},
    "central": {"central", "区域中心", "區域中心", "中心"},
    "area": {"area", "coords", "限制区域", "限制區域", "区域", "區域"},
    "crs": {"coord", "座标系统", "座標系統", "coordinatesystem", "crs"},
    "height": {"height", "限制高度"},
    "url": {"url", "公告网址", "公告網址"},
    "phone": {"phone", "电话", "電話"},
    "lon_min": {"lonmin", "经度最小", "經度最小", "最小经度"},
    "lon_max": {"lonmax", "经度最大", "經度最大", "最大经度"},
    "lat_min": {"latmin", "纬度最小", "緯度最小", "最小纬度"},
    "lat_max": {"latmax", "纬度最大", "緯度最大", "最大纬度"},
}
NORMALIZED_ALIASES = {
    key: {_normalized_header(alias) for alias in aliases}
    for key, aliases in HEADER_ALIASES.items()
}


def _column_map(headers: list[str]) -> dict[str, int]:
    result: dict[str, int] = {}
    for index, header in enumerate(headers):
        normalized = _normalized_header(header)
        for canonical, aliases in NORMALIZED_ALIASES.items():
            if normalized in aliases and canonical not in result:
                result[canonical] = index
    # In the legacy layout "Coords" sometimes holds WGS84 instead of geometry.
    explicit_area = next(
        (
            index
            for index, header in enumerate(headers)
            if _normalized_header(header)
            in {"area", "限制区域", "限制區域", "区域", "區域"}
        ),
        None,
    )
    if explicit_area is not None:
        result["area"] = explicit_area
    area_index = result.get("area")
    if area_index is not None:
        header = _normalized_header(headers[area_index])
        if header in {"coord", "座标系统", "座標系統"} and "crs" not in result:
            result["crs"] = area_index
            result.pop("area", None)
    return result


def _get(row: list[str], columns: dict[str, int], key: str) -> str:
    index = columns.get(key)
    if index is None or index >= len(row):
        return ""
    return _clean(row[index])


def _parse_datetime(value: str, timezone_name: str) -> datetime | None:
    text = value.strip()
    if not text:
        return None
    text = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        parsed = None
    if parsed is not None:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=_timezone(timezone_name))
        return parsed.astimezone(_timezone(timezone_name))
    for pattern in ("%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y/%m/%d"):
        try:
            parsed = datetime.strptime(text, pattern)
        except ValueError:
            continue
        return parsed.replace(tzinfo=_timezone(timezone_name))
    return None


def _timezone(name: str):
    try:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        return ZoneInfo(name)
    except (KeyError, ValueError, ZoneInfoNotFoundError):
        return UTC


DATE_PATTERNS = (
    re.compile(r"(?<!\d)((?:19|20)\d{6})(?!\d)"),
    re.compile(r"(?<!\d)((?:19|20)\d{2}[-/.]\d{1,2}[-/.]\d{1,2})(?!\d)"),
)
ALL_DATE_TOKEN_PATTERN = re.compile(
    r"(?<!\d)(?:"
    r"(?:19|20)\d{2}[-/.]\d{1,2}[-/.]\d{1,2}"
    r"|(?:19|20)\d{6}"
    r")(?!\d)"
)


def _extract_dates(value: str) -> list[date]:
    parsed: list[date] = []
    seen: set[date] = set()
    for pattern in DATE_PATTERNS:
        for match in pattern.finditer(value):
            token = match.group(1)
            try:
                if re.fullmatch(r"\d{8}", token):
                    item = datetime.strptime(token, "%Y%m%d").date()
                else:
                    item = datetime.strptime(
                        re.sub(r"[-/.]", "-", token),
                        "%Y-%m-%d",
                    ).date()
            except ValueError:
                continue
            if item not in seen:
                seen.add(item)
                parsed.append(item)
    return parsed


def _invalid_date_tokens(value: str) -> list[str]:
    invalid: list[str] = []
    for match in ALL_DATE_TOKEN_PATTERN.finditer(value):
        token = match.group(0)
        try:
            if re.fullmatch(r"\d{8}", token):
                datetime.strptime(token, "%Y%m%d")
            else:
                datetime.strptime(
                    re.sub(r"[-/.]", "-", token),
                    "%Y-%m-%d",
                )
        except ValueError:
            invalid.append(token)
    return invalid


def _parse_clock(value: str) -> tuple[time | None, str]:
    text = value.strip()
    if not text:
        return None, ""
    raw = text
    if re.fullmatch(r"\d{1,6}", text):
        digits = text.zfill(6)
        hour, minute, second = int(digits[:2]), int(digits[2:4]), int(digits[4:6])
    else:
        match = re.fullmatch(
            r"(\d{1,2}):(\d{2})(?::(\d{2}))?(?:\.(\d+))?",
            text,
        )
        if not match:
            return None, raw
        hour = int(match.group(1))
        minute = int(match.group(2))
        second = int(match.group(3) or 0)
    if hour > 23 or minute > 59 or second > 59:
        return None, raw
    return time(hour, minute, second), raw


def _format_datetime(value: datetime) -> str:
    return value.isoformat(timespec="seconds")


def _time_range(
    row: list[str],
    columns: dict[str, int],
    timezone_name: str,
) -> tuple[datetime | None, datetime | None, list[dict[str, Any]]]:
    warnings: list[dict[str, Any]] = []
    date_text = _get(row, columns, "date")
    start_date_text = _get(row, columns, "start_date")
    end_date_text = _get(row, columns, "end_date")
    start_text = _get(row, columns, "start")
    end_text = _get(row, columns, "end")
    for invalid_token in _invalid_date_tokens(date_text):
        warnings.append(
            {
                "code": "invalid_date",
                "message": f"非法日期保留原文并跳过展开：{invalid_token}",
            }
        )
    if "~" in date_text:
        parts = [part.strip() for part in date_text.split("~", 1)]
        start = _parse_datetime(parts[0], timezone_name)
        end = _parse_datetime(parts[1], timezone_name)
        if start is not None:
            if end is None:
                end = start
            if end < start:
                warnings.append(
                    {
                        "code": "end_before_start",
                        "message": f"结束时间早于开始时间：{date_text}",
                    }
                )
                end = start
            return start, end, warnings

    if not date_text and (start_date_text or end_date_text):
        start_dates = _extract_dates(start_date_text)
        end_dates = _extract_dates(end_date_text)
        if not start_dates:
            warnings.append(
                {
                    "code": "invalid_date",
                    "message": (
                        "无法识别开始日期："
                        f"{start_date_text or end_date_text or '(空)'}"
                    ),
                }
            )
            return None, None, warnings
        start_clock, _ = _parse_clock(start_text)
        end_clock, _ = _parse_clock(end_text)
        start = datetime.combine(
            start_dates[0],
            start_clock or time.min,
            tzinfo=_timezone(timezone_name),
        )
        end = datetime.combine(
            end_dates[0] if end_dates else start_dates[0],
            end_clock or time(23, 59, 59),
            tzinfo=_timezone(timezone_name),
        )
        if start_clock is None:
            warnings.append(
                {
                    "code": "missing_start_time",
                    "message": (
                        "开始时间缺失或非法，已按当日 00:00 标记："
                        f"{start_text or '(空)'}"
                    ),
                }
            )
        if end_clock is None:
            warnings.append(
                {
                    "code": "missing_end_time",
                    "message": (
                        "结束时间缺失或非法，已按当日 23:59:59 标记："
                        f"{end_text or '(空)'}"
                    ),
                }
            )
        if end <= start:
            warnings.append(
                {
                    "code": "non_positive_duration",
                    "message": (
                        "开始时间和结束时间没有形成正时长："
                        f"{_format_datetime(start)} 至 {_format_datetime(end)}"
                    ),
                }
            )
            end = start
        return start, end, warnings

    dates = _extract_dates(date_text)
    if not dates:
        full_start = _parse_datetime(start_text, timezone_name)
        full_end = _parse_datetime(end_text, timezone_name)
        if full_start is not None:
            return full_start, full_end or full_start, warnings
        warnings.append(
            {
                "code": "invalid_date",
                "message": f"无法识别日期：{date_text or start_text or end_text or '(空)'}",
            }
        )
        return None, None, warnings

    selected_date = dates[0]
    start_clock, _ = _parse_clock(start_text)
    end_clock, _ = _parse_clock(end_text)
    if start_clock is None:
        start = datetime.combine(
            selected_date, time.min, tzinfo=_timezone(timezone_name)
        )
        warnings.append(
            {
                "code": "missing_start_time",
                "message": f"开始时间缺失或非法，已按当日 00:00 标记：{start_text or '(空)'}",
            }
        )
    else:
        start = datetime.combine(
            selected_date,
            start_clock,
            tzinfo=_timezone(timezone_name),
        )
    if end_clock is None:
        end = datetime.combine(
            selected_date,
            time(23, 59, 59),
            tzinfo=_timezone(timezone_name),
        )
        warnings.append(
            {
                "code": "missing_end_time",
                "message": f"结束时间缺失或非法，已按当日 23:59:59 标记：{end_text or '(空)'}",
            }
        )
    else:
        end = datetime.combine(
            selected_date, end_clock, tzinfo=_timezone(timezone_name)
        )
    if end <= start:
        warnings.append(
            {
                "code": "non_positive_duration",
                "message": (
                    f"开始时间和结束时间没有形成正时长："
                    f"{_format_datetime(start)} 至 {_format_datetime(end)}"
                ),
            }
        )
        end = start
    return start, end, warnings


PAIR_PATTERN = re.compile(
    r"(?<!\d)([+-]?(?:1[0-7]\d|180|\d{1,2})(?:\.\d+)?)"
    r"\s*[,，]\s*"
    r"([+-]?(?:[0-8]?\d|90)(?:\.\d+)?)(?!\d)"
)


def _coordinate_pairs(value: str) -> list[list[float]]:
    pairs: list[list[float]] = []
    for match in PAIR_PATTERN.finditer(value):
        lon, lat = float(match.group(1)), float(match.group(2))
        if -180 <= lon <= 180 and -90 <= lat <= 90:
            pairs.append([lon, lat])
    return pairs


def _round_geometry(pairs: list[list[float]]) -> list[list[float]]:
    return [[round(lon, 6), round(lat, 6)] for lon, lat in pairs]


def _geometry(value: str, central: str) -> dict[str, Any] | None:
    points = _round_geometry(_coordinate_pairs(value))
    if len(points) >= 3 and points[0] != points[-1]:
        points.append(points[0])
    if len(points) < 3:
        center_points = _round_geometry(_coordinate_pairs(central))
        if not center_points:
            return None
        lon, lat = center_points[0]
        return {
            "geometry_type": "Point",
            "coordinates": [lon, lat],
            "centroid": [lon, lat],
            "bbox": [lon, lat, lon, lat],
        }
    xs = [item[0] for item in points]
    ys = [item[1] for item in points]
    centroid = [sum(xs[:-1] if points[0] == points[-1] else xs), 0.0]
    source_points = points[:-1] if points[0] == points[-1] else points
    centroid = [
        round(sum(item[0] for item in source_points) / len(source_points), 6),
        round(sum(item[1] for item in source_points) / len(source_points), 6),
    ]
    geometry_hash = sha256(
        json.dumps(points, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:12]
    return {
        "geometry_type": "Polygon",
        "coordinates": [points],
        "centroid": centroid,
        "bbox": [
            round(min(xs), 6),
            round(min(ys), 6),
            round(max(xs), 6),
            round(max(ys), 6),
        ],
        "geometry_hash": geometry_hash,
    }


def _geometry_from_bounds(
    lon_min: str,
    lon_max: str,
    lat_min: str,
    lat_max: str,
) -> dict[str, Any] | None:
    try:
        west, east, south, north = (
            float(lon_min),
            float(lon_max),
            float(lat_min),
            float(lat_max),
        )
    except (TypeError, ValueError):
        return None
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        return None
    points = [
        [round(west, 6), round(south, 6)],
        [round(east, 6), round(south, 6)],
        [round(east, 6), round(north, 6)],
        [round(west, 6), round(north, 6)],
        [round(west, 6), round(south, 6)],
    ]
    return {
        "geometry_type": "Polygon",
        "coordinates": [points],
        "centroid": [
            round((west + east) / 2, 6),
            round((south + north) / 2, 6),
        ],
        "bbox": [west, south, east, north],
        "geometry_hash": sha256(
            json.dumps(points, separators=(",", ":")).encode("utf-8")
        ).hexdigest()[:12],
    }


def _wkt(geometry: dict[str, Any] | None) -> str:
    if not geometry:
        return ""
    if geometry["geometry_type"] == "Point":
        lon, lat = geometry["coordinates"]
        return f"POINT ({lon} {lat})"
    points = geometry["coordinates"][0]
    return "POLYGON ((" + ", ".join(f"{lon} {lat}" for lon, lat in points) + "))"


def _record(
    *,
    record_id: str,
    char_start: int,
    unit: str,
    location: str,
    time_start: datetime | None,
    time_end: datetime | None,
    event_surface: str,
    title: str,
    event_type: str,
    attributes: dict[str, Any],
) -> tuple[DeterministicRecord, str]:
    start_text = _format_datetime(time_start) if time_start else "未知时间"
    parts = [f"{unit}参与{event_surface}，发生于{location}，时间{start_text}"]
    if time_end and time_end != time_start:
        parts.append(f"至{_format_datetime(time_end)}")
    parts.append("。")
    sentence = "".join(parts)
    unit_offset = sentence.find(unit)
    event_offset = sentence.find(event_surface)
    location_offset = sentence.find(location)
    mentions = (
        MentionSpec(
            key="unit",
            surface=unit,
            entity_type="Organization",
            offset=unit_offset,
            attributes={"source": "deterministic_adapter"},
        ),
        MentionSpec(
            key="event",
            surface=event_surface,
            entity_type="Event",
            offset=event_offset,
            attributes={"source": "deterministic_adapter"},
        ),
        MentionSpec(
            key="location",
            surface=location,
            entity_type="Location",
            offset=location_offset,
            attributes={
                "source": "deterministic_adapter",
                **{
                    key: value
                    for key, value in attributes.items()
                    if key
                    in {
                        "coordinates",
                        "centroid",
                        "bbox",
                        "geometry_type",
                        "crs",
                        "geometry_hash",
                        "wkt",
                    }
                },
            },
        ),
    )
    time_expression = (
        f"{_format_datetime(time_start)}~{_format_datetime(time_end)}"
        if time_start and time_end
        else start_text
    )
    relations = (
        RelationSpec(
            subject_key="unit",
            predicate_raw="参与",
            object_key="event",
            offset=min(unit_offset, event_offset),
            time_expression=time_expression,
        ),
        RelationSpec(
            subject_key="event",
            predicate_raw="发生于",
            object_key="location",
            offset=min(event_offset, location_offset),
            time_expression=time_expression,
        ),
    )
    return (
        DeterministicRecord(
            record_id=record_id,
            sentence=sentence,
            char_start=char_start,
            event_type=event_type,
            title=title,
            time_expression=time_expression,
            location_key="location",
            participant_keys=("unit",),
            mentions=mentions,
            relations=relations,
            attributes=attributes,
        ),
        sentence,
    )


def parse_shooting_bulletin_entries(
    entries: Iterable[tuple[str, bytes]],
    *,
    timezone_name: str = DEFAULT_TIMEZONE,
    source_label: str = "",
) -> DeterministicParseResult:
    warnings: list[dict[str, Any]] = []
    source_entries = list(entries)
    by_hash: dict[str, tuple[str, bytes]] = {}
    duplicate_files = 0
    for name, content in source_entries:
        digest = sha256(content).hexdigest()
        if digest in by_hash:
            duplicate_files += 1
            continue
        by_hash[digest] = (name, content)

    candidate_records: list[dict[str, Any]] = []
    row_count = 0
    for path, content in by_hash.values():
        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError as error:
            warnings.append(
                {
                    "code": "file_encoding_error",
                    "message": f"{path} 不是 UTF-8 编码：{error}",
                }
            )
            continue
        reader = csv.reader(io.StringIO(text))
        rows = list(reader)
        if not rows:
            continue
        columns = _column_map(rows[0])
        if not {"date", "start", "end"} & set(columns):
            warnings.append(
                {
                    "code": "unknown_header",
                    "message": f"{path} 表头无法识别，已跳过。",
                }
            )
            continue
        for row_number, row in enumerate(rows[1:], start=2):
            if not any(_clean(cell) for cell in row):
                continue
            row_count += 1
            start, end, row_warnings = _time_range(
                row,
                columns,
                timezone_name,
            )
            warnings.extend(
                {
                    **item,
                    "file": path,
                    "row": row_number,
                }
                for item in row_warnings
            )
            if start is None:
                continue
            unit = _get(row, columns, "unit") or "海军司令部"
            announce = _get(row, columns, "announce") or "靶区实弹射击"
            announce_no = _get(row, columns, "announce_no")
            cause = _get(row, columns, "cause") or announce
            category = _get(row, columns, "category") or "射击通报"
            height = _get(row, columns, "height")
            url = _get(row, columns, "url")
            crs = _get(row, columns, "crs")
            area_raw = _get(row, columns, "area")
            central_raw = _get(row, columns, "central")
            if (
                area_raw
                and not central_raw
                and re.fullmatch(r"(?i)(?:WGS\s*84|WGS-84|GCJ-02|CGCS2000)", area_raw)
            ):
                crs = crs or area_raw
                area_raw = ""
            geometry = _geometry(area_raw, central_raw)
            if geometry is None:
                geometry = _geometry_from_bounds(
                    _get(row, columns, "lon_min"),
                    _get(row, columns, "lon_max"),
                    _get(row, columns, "lat_min"),
                    _get(row, columns, "lat_max"),
                )
            if area_raw and geometry is None:
                warnings.append(
                    {
                        "code": "unknown_area_format",
                        "file": path,
                        "row": row_number,
                        "message": f"无法解析区域坐标：{area_raw[:160]}",
                    }
                )
            if geometry and not crs:
                crs = "WGS84"
            raw_time = _get(row, columns, "date") or "~".join(
                part
                for part in (
                    _get(row, columns, "start_date"),
                    _get(row, columns, "end_date"),
                )
                if part
            )
            if "~" not in _get(row, columns, "date"):
                dates = _extract_dates(_get(row, columns, "date"))
                if len(dates) > 1:
                    start_clock, _ = _parse_clock(_get(row, columns, "start"))
                    end_clock, _ = _parse_clock(_get(row, columns, "end"))
                    for selected in dates:
                        expanded_start = datetime.combine(
                            selected,
                            start_clock or time.min,
                            tzinfo=_timezone(timezone_name),
                        )
                        expanded_end = datetime.combine(
                            selected,
                            end_clock or time(23, 59, 59),
                            tzinfo=_timezone(timezone_name),
                        )
                        expanded_end = max(expanded_start, expanded_end)
                        candidate_records.append(
                            {
                                "file": path,
                                "row": row_number,
                                "unit": unit,
                                "announce": announce,
                                "announce_no": announce_no,
                                "cause": cause,
                                "category": category,
                                "height": height,
                                "url": url,
                                "crs": crs,
                                "geometry": geometry,
                                "start": expanded_start,
                                "end": expanded_end,
                                "raw_time": raw_time,
                            }
                        )
                    continue
            candidate_records.append(
                {
                    "file": path,
                    "row": row_number,
                    "unit": unit,
                    "announce": announce,
                    "announce_no": announce_no,
                    "cause": cause,
                    "category": category,
                    "height": height,
                    "url": url,
                    "crs": crs,
                    "geometry": geometry,
                    "start": start,
                    "end": end,
                    "raw_time": raw_time,
                }
            )

    unique_events: list[dict[str, Any]] = []
    seen_fingerprints: set[str] = set()
    duplicate_events = 0
    for item in candidate_records:
        geometry_hash = (
            str(item["geometry"].get("geometry_hash") or "") if item["geometry"] else ""
        )
        fingerprint = sha256(
            "\0".join(
                [
                    item["announce_no"] or item["announce"],
                    item["unit"],
                    item["start"].isoformat(),
                    item["end"].isoformat() if item["end"] else "",
                    geometry_hash,
                    item["cause"],
                    item["category"],
                ]
            ).encode("utf-8")
        ).hexdigest()
        if fingerprint in seen_fingerprints:
            duplicate_events += 1
            continue
        seen_fingerprints.add(fingerprint)
        item["fingerprint"] = fingerprint
        unique_events.append(item)

    groups: dict[str, list[dict[str, Any]]] = {}
    for item in unique_events:
        if item["announce_no"]:
            groups.setdefault(item["announce_no"], []).append(item)
    for items in groups.values():
        items.sort(key=lambda item: (item["start"], item["fingerprint"]))
        for index, item in enumerate(items, start=1):
            item["revision_sequence"] = index
            item["supersedes"] = items[index - 2]["fingerprint"] if index > 1 else ""

    locations: dict[str, str] = {}
    for item in unique_events:
        geometry = item["geometry"]
        hash_part = (
            str(geometry.get("geometry_hash") or "")
            if geometry
            else item["fingerprint"][:8]
        )
        label_prefix = item["announce_no"] or f"区域-{hash_part[:6]}"
        if hash_part not in locations:
            locations[hash_part] = f"{label_prefix}限制区"
        item["location_name"] = locations[hash_part]

    records: list[DeterministicRecord] = []
    sentences: list[str] = []
    cursor = 0
    for index, item in enumerate(unique_events, start=1):
        geometry = item["geometry"] or {}
        attributes = {
            "notice_number": item["announce_no"],
            "announcement": item["announce"],
            "cause": item["cause"],
            "category": item["category"],
            "height": item["height"],
            "url": item["url"],
            "crs": item["crs"] or "WGS84",
            "source_file": item["file"],
            "source_row": item["row"],
            "time_raw_text": item["raw_time"],
            "event_fingerprint": item["fingerprint"],
            "revision_sequence": item.get("revision_sequence", 1),
            "supersedes_event_fingerprint": item.get("supersedes", ""),
            **geometry,
        }
        if geometry:
            attributes["wkt"] = _wkt(geometry)
        record, sentence = _record(
            record_id=f"shoot-{index}",
            char_start=cursor,
            unit=item["unit"],
            location=item["location_name"],
            time_start=item["start"],
            time_end=item["end"],
            event_surface="实弹射击",
            title=(
                f"{item['announce_no'] or '射击公告'} {item['location_name']}实弹射击"
            ),
            event_type="实弹射击",
            attributes=attributes,
        )
        records.append(record)
        sentences.append(sentence)
        cursor += len(sentence) + 2
        if len(records) >= MAX_DETERMINISTIC_EVENTS:
            warnings.append(
                {
                    "code": "deterministic_event_limit",
                    "message": (
                        f"事件数量超过 {MAX_DETERMINISTIC_EVENTS}，后续记录未处理。"
                    ),
                }
            )
            break

    text = "\n\n".join(sentences)
    blocks: list[TextBlock] = []
    cursor = 0
    for index, record in enumerate(records, start=1):
        record = DeterministicRecord(
            **{
                **record.__dict__,
                "char_start": cursor,
            }
        )
        records[index - 1] = record
        blocks.append(
            TextBlock(
                start=cursor,
                end=cursor + len(record.sentence),
                page=1,
                paragraph=index,
                kind="deterministic",
            )
        )
        cursor += len(record.sentence) + 2
    warnings.extend(
        {
            "code": "duplicate_event",
            "message": f"业务事件去重跳过 {duplicate_events} 条重复记录。",
        }
        for _ in ([1] if duplicate_events else [])
    )
    aggregated_warnings = _aggregate_warnings(warnings)
    metadata = {
        "parser": DETERMINISTIC_PARSER_VERSION,
        "adapter": "shooting_bulletin",
        "source_label": source_label,
        "source_file_count": len(source_entries),
        "unique_file_count": len(by_hash),
        "duplicate_file_count": duplicate_files,
        "row_count": row_count,
        "event_count": len(records),
        "duplicate_event_count": duplicate_events,
        "warning_count": len(aggregated_warnings),
        "excluded_files": sorted(EXCLUDED_SHOOTING_FILES),
    }
    return DeterministicParseResult(
        records=records,
        text=text,
        blocks=blocks,
        metadata=metadata,
        warnings=aggregated_warnings,
        media_type="text/csv" if source_label.endswith(".csv") else "application/zip",
    )


def parse_shooting_bulletin_csv(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    return parse_shooting_bulletin_entries(
        [(filename, content)],
        source_label=filename,
    )


def _xlsx_csv_entries(
    filename: str,
    content: bytes,
) -> list[tuple[str, bytes]]:
    try:
        from openpyxl import load_workbook

        workbook = load_workbook(
            io.BytesIO(content),
            read_only=True,
            data_only=True,
        )
    except Exception as error:
        raise ValueError(
            f"Excel 工作簿无法解析：{type(error).__name__}: {error}"
        ) from error
    entries: list[tuple[str, bytes]] = []
    for sheet in workbook.worksheets:
        rows = [
            ["" if value is None else str(value) for value in row]
            for row in sheet.iter_rows(values_only=True)
        ]
        header_index = next(
            (
                index
                for index, row in enumerate(rows[:12])
                if {"date", "start", "end", "area", "coords"} & set(_column_map(row))
            ),
            None,
        )
        if header_index is None:
            continue
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        for row in rows[header_index:]:
            writer.writerow([_clean(value) for value in row])
        entries.append(
            (
                f"{filename}#{sheet.title}.csv",
                buffer.getvalue().encode("utf-8-sig"),
            )
        )
    if not entries:
        raise ValueError("Excel 中未找到可识别的射击公告表头")
    return entries


def parse_shooting_bulletin_xlsx(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    return parse_shooting_bulletin_entries(
        _xlsx_csv_entries(filename, content),
        source_label=filename,
    )


def parse_shooting_bulletin_zip(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    archive = expand_homogeneous_zip(
        filename,
        content,
        allowed_groups={"tabular_group"},
        ignored_names=EXCLUDED_SHOOTING_FILES,
    )
    entries: list[tuple[str, bytes]] = []
    for member in archive.members:
        if member.file_type == "excel":
            entries.extend(_xlsx_csv_entries(member.filename, member.content))
        else:
            entries.append((member.path, member.content))
    result = parse_shooting_bulletin_entries(
        entries,
        source_label=filename,
    )
    warnings = list(result.warnings)
    if archive.ignored_files:
        warnings.append(
            {
                "code": "zip_members_ignored",
                "message": (
                    f"ZIP 内跳过 {len(archive.ignored_files)} 个汇总或系统文件："
                    + "、".join(archive.ignored_files)
                ),
            }
        )
    return DeterministicParseResult(
        records=result.records,
        text=result.text,
        blocks=result.blocks,
        metadata={
            **result.metadata,
            "archive_member_count": len(archive.members),
            "archive_ignored_files": archive.ignored_files,
            "archive_uncompressed_size": archive.uncompressed_size,
        },
        warnings=warnings,
        media_type=result.media_type,
        page_count=result.page_count,
    )


def extract_image_records_from_ocr(
    *,
    filename: str,
    width: int,
    height: int,
    observed_at: str,
    ocr_lines: list[dict[str, Any]],
    rectangles: list[list[float]],
) -> DeterministicParseResult:
    warnings: list[dict[str, Any]] = []
    hull_pattern = HULL_NUMBER_PATTERN
    class_patterns = (
        ("驱逐", "驱逐舰"),
        ("巡防", "巡防舰"),
        ("巡逻", "巡逻舰"),
        ("导弹艇", "导弹艇"),
        ("船坞", "船坞运输舰"),
        ("辅助", "辅助船"),
    )
    activity_patterns = (
        "靠泊补给",
        "出航准备",
        "外防波堤警戒",
        "待命驻泊",
        "锚泊待命",
        "编队待命",
        "出港警戒",
        "航道巡逻",
        "舾装维修",
        "补给检修",
        "巡逻待机",
        "航行",
        "维修",
        "靠泊",
    )
    location_markers = (
        "北部防波堤泊位",
        "北湾内泊位",
        "中央突堤",
        "主航道",
        "南部主码头",
        "南部修船区",
        "西侧泊位",
    )
    location_lines = [
        item
        for item in ocr_lines
        if any(marker in str(item.get("text") or "") for marker in location_markers)
    ]
    class_lines = [
        item
        for item in ocr_lines
        if any(
            marker in str(item.get("text") or "") for marker, _label in class_patterns
        )
    ]
    activity_lines = [
        item
        for item in ocr_lines
        if any(marker in str(item.get("text") or "") for marker in activity_patterns)
    ]
    records: list[DeterministicRecord] = []
    cursor = 0
    seen_hulls: set[str] = set()
    unused_rectangles = list(enumerate(rectangles))
    had_rectangles = bool(rectangles)
    hull_lines: list[tuple[dict[str, Any], str]] = []
    for item in ocr_lines:
        match = hull_pattern.search(_clean(item.get("text")).upper())
        if match:
            hull_lines.append((item, match.group(1).upper()))
    truncated_lines: set[tuple[str, int, int]] = set()
    for item, hull in hull_lines:
        prefix, _, digits = hull.partition("-")
        if not digits:
            continue
        for other_item, other_hull in hull_lines:
            other_prefix, _, other_digits = other_hull.partition("-")
            if (
                other_prefix == prefix
                and len(other_digits) > len(digits)
                and other_digits.startswith(digits)
                and math.hypot(
                    float(item["x"]) - float(other_item["x"]),
                    float(item["y"]) - float(other_item["y"]),
                )
                <= 180
            ):
                truncated_lines.add(
                    (
                        hull,
                        round(float(item["x"]) / 12),
                        round(float(item["y"]) / 12),
                    )
                )
                break
    filtered_ocr_lines: list[dict[str, Any]] = []
    for item in ocr_lines:
        match = hull_pattern.search(_clean(item.get("text")).upper())
        key = (
            match.group(1).upper() if match else "",
            round(float(item["x"]) / 12),
            round(float(item["y"]) / 12),
        )
        if key not in truncated_lines:
            filtered_ocr_lines.append(item)
    ocr_lines = filtered_ocr_lines
    for line in sorted(
        ocr_lines,
        key=lambda item: (
            round(float(item["y"]) / 12),
            round(float(item["x"]) / 12),
            -len(str(item.get("text") or "")),
        ),
    ):
        text = _clean(line.get("text"))
        match = hull_pattern.search(text)
        if not match:
            continue
        hull = match.group(1).upper()
        if hull in seen_hulls:
            continue
        seen_hulls.add(hull)
        x = float(line["x"])
        y = float(line["y"])
        if unused_rectangles:
            rectangle_position, (_, (box_x, box_y, box_w, box_h)) = min(
                enumerate(unused_rectangles),
                key=lambda entry: math.hypot(
                    entry[1][1][0] + entry[1][1][2] / 2 - x,
                    entry[1][1][1] + entry[1][1][3] / 2 - y,
                ),
            )
            distance_to_box = math.hypot(
                box_x + box_w / 2 - x,
                box_y + box_h / 2 - y,
            )
            if distance_to_box > 120:
                continue
            unused_rectangles.pop(rectangle_position)
        elif had_rectangles:
            continue
        else:
            box_x, box_y, box_w, box_h = (
                x,
                y,
                float(line.get("width") or 20),
                float(line.get("height") or 10),
            )
        local_lines = [
            item
            for item in ocr_lines
            if math.hypot(
                float(item["x"]) - x,
                float(item["y"]) - y,
            )
            <= 150
        ]
        context = " ".join(_clean(item.get("text")) for item in local_lines)
        ship_class = next(
            (label for marker, label in class_patterns if marker in context),
            "未分类舰船",
        )
        activity = next(
            (label for label in activity_patterns if label in context),
            "状态待确认",
        )
        location = next(
            (label for label in location_markers if label in context),
            "",
        )
        if ship_class == "未分类舰船" and class_lines:
            nearest_class = min(
                class_lines,
                key=lambda item: math.hypot(
                    float(item["x"]) - x,
                    float(item["y"]) - y,
                ),
            )
            if (
                math.hypot(float(nearest_class["x"]) - x, float(nearest_class["y"]) - y)
                <= 300
            ):
                class_context = _clean(nearest_class.get("text"))
                ship_class = next(
                    (
                        label
                        for marker, label in class_patterns
                        if marker in class_context
                    ),
                    ship_class,
                )
        if activity == "状态待确认" and activity_lines:
            nearest_activity = min(
                activity_lines,
                key=lambda item: math.hypot(
                    float(item["x"]) - x,
                    float(item["y"]) - y,
                ),
            )
            if (
                math.hypot(
                    float(nearest_activity["x"]) - x, float(nearest_activity["y"]) - y
                )
                <= 240
            ):
                activity_context = _clean(nearest_activity.get("text"))
                activity = next(
                    (label for label in activity_patterns if label in activity_context),
                    activity,
                )
        if not location and location_lines:
            closest_location = min(
                location_lines,
                key=lambda item: math.hypot(
                    float(item["x"]) - x,
                    float(item["y"]) - y,
                ),
            )
            if (
                math.hypot(
                    float(closest_location["x"]) - x,
                    float(closest_location["y"]) - y,
                )
                <= 350
            ):
                location = next(
                    (
                        marker
                        for marker in location_markers
                        if marker in _clean(closest_location.get("text"))
                    ),
                    "",
                )
        location = location or "图像标注区域"
        if activity == "状态待确认":
            activity = (
                "维修"
                if "修船" in location
                else "航行"
                if "航道" in location
                else "待命驻泊"
                if location != "图像标注区域"
                else "状态待确认"
            )
        sentence = f"{observed_at} {hull} 位于{location}，执行{activity}。"
        shifts = [
            ("ship", hull, "Equipment", sentence.find(hull)),
            ("location", location, "Location", sentence.find(location)),
        ]
        mentions = tuple(
            MentionSpec(
                key=key,
                surface=surface,
                entity_type=entity_type,
                offset=offset,
                attributes={
                    "source": "image_annotation_adapter",
                    "ship_class": ship_class if key == "ship" else "",
                    "image_width": width if key == "ship" else None,
                    "image_height": height if key == "ship" else None,
                    "bbox_px": [
                        round(box_x, 1),
                        round(box_y, 1),
                        round(box_w, 1),
                        round(box_h, 1),
                    ]
                    if key == "ship"
                    else None,
                },
            )
            for key, surface, entity_type, offset in shifts
        )
        predicate = (
            "驻泊"
            if activity in {"靠泊", "靠泊补给", "待命驻泊", "锚泊待命", "编队待命"}
            else "位于"
        )
        relation = RelationSpec(
            subject_key="ship",
            predicate_raw=predicate,
            object_key="location",
            offset=min(item.offset for item in mentions if item.offset >= 0),
            time_expression=observed_at,
        )
        record = DeterministicRecord(
            record_id=f"image-{len(records) + 1}",
            sentence=sentence,
            char_start=cursor,
            event_type="舰船行动",
            title=f"{hull} {activity}",
            time_expression=observed_at,
            location_key="location",
            participant_keys=("ship",),
            mentions=mentions,
            relations=(relation,),
            attributes={
                "ship_class": ship_class,
                "activity": activity,
                "bbox_px": [
                    round(box_x, 1),
                    round(box_y, 1),
                    round(box_w, 1),
                    round(box_h, 1),
                ],
                "image_width": width,
                "image_height": height,
                "ocr_text": context,
                "source_file": filename,
            },
        )
        records.append(record)
        cursor += len(sentence) + 2
        if len(records) >= MAX_DETERMINISTIC_EVENTS:
            break
    if not records:
        warnings.append(
            {
                "code": "image_annotations_not_found",
                "message": "未检测到可关联的舰船舷号和标注框。",
            }
        )
    text = "\n\n".join(record.sentence for record in records)
    blocks = [
        TextBlock(
            start=record.char_start,
            end=record.char_start + len(record.sentence),
            page=1,
            paragraph=index,
            kind="deterministic",
        )
        for index, record in enumerate(records, start=1)
    ]
    return DeterministicParseResult(
        records=records,
        text=text,
        blocks=blocks,
        metadata={
            "parser": DETERMINISTIC_PARSER_VERSION,
            "adapter": "image_annotation",
            "source_file": filename,
            "image_width": width,
            "image_height": height,
            "rectangle_count": len(rectangles),
            "ocr_line_count": len(ocr_lines),
            "event_count": len(records),
            "observed_at": observed_at,
        },
        warnings=warnings,
        media_type=f"image/{Path(filename).suffix.lower().lstrip('.')}",
    )


def _merge_ocr_lines_by_row(
    lines: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Join OCR fragments on the same visual line before hull matching."""
    ordered = sorted(
        lines,
        key=lambda item: (float(item["y"]), float(item["x"])),
    )
    rows: list[list[dict[str, Any]]] = []
    for item in ordered:
        item_height = max(1.0, float(item.get("height") or 10))
        if not rows:
            rows.append([item])
            continue
        current = rows[-1]
        current_y = sum(float(value["y"]) for value in current) / len(current)
        current_height = max(
            item_height,
            *(float(value.get("height") or 10) for value in current),
        )
        previous_x = max(float(value["x"]) for value in current)
        current_x = float(item["x"])
        if abs(float(item["y"]) - current_y) <= max(
            10.0, current_height * 0.8
        ) and current_x - previous_x <= max(48.0, current_height * 3.5):
            current.append(item)
        else:
            rows.append([item])

    merged: list[dict[str, Any]] = []
    for row in rows:
        if len(row) < 2:
            continue
        ordered_row = sorted(row, key=lambda item: float(item["x"]))
        left = min(float(item["x"]) for item in ordered_row)
        right = max(float(item["x"]) for item in ordered_row)
        merged.append(
            {
                "text": "".join(str(item.get("text") or "") for item in ordered_row),
                "x": (left + right) / 2,
                "y": sum(float(item["y"]) for item in ordered_row) / len(ordered_row),
                "width": max(1.0, right - left),
                "height": max(float(item.get("height") or 10) for item in ordered_row),
            }
        )
    return merged


def _hull_candidates_from_ocr(
    text: str,
) -> list[str]:
    normalized = _clean(text).upper()
    candidates = [
        match.group(1).upper() for match in HULL_NUMBER_PATTERN.finditer(normalized)
    ]
    for match in re.finditer(r"(?<![A-Z0-9])([A-Z])(\d{3,4})(?![0-9])", normalized):
        prefix, digits = match.groups()
        if prefix in {"D", "F", "P", "M", "L", "S", "A"}:
            candidates.append(f"{prefix}-{digits}")
    for match in re.finditer(r"\b[5$]\s*-\s*(\d{4})\b", normalized):
        candidates.append(f"S-{match.group(1)}")
    return sorted(
        {
            candidate
            for candidate in candidates
            if HULL_NUMBER_PATTERN.fullmatch(candidate)
        },
        key=lambda value: (-len(value), value),
    )


def parse_annotated_image(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    try:
        import cv2
        import numpy as np
        import pytesseract
        from PIL import Image
        from pytesseract import Output
    except Exception as error:
        raise ValueError(
            f"图片标注解析依赖不可用：{type(error).__name__}: {error}"
        ) from error

    image = cv2.imdecode(np.frombuffer(content, np.uint8), cv2.IMREAD_COLOR)
    if image is None:
        raise ValueError("图片无法解码")
    height, width = image.shape[:2]
    languages = "chi_sim+eng"

    def read_ocr_lines(
        target,
        *,
        offset_x: float = 0,
        offset_y: float = 0,
        scale: float = 1,
    ) -> list[dict[str, Any]]:
        try:
            data = pytesseract.image_to_data(
                target,
                lang=languages,
                output_type=Output.DICT,
                config="--psm 11",
            )
        except Exception:  # noqa: BLE001
            data = pytesseract.image_to_data(
                Image.open(io.BytesIO(content)).convert("RGB")
                if scale == 1
                else Image.fromarray(cv2.cvtColor(target, cv2.COLOR_BGR2RGB)),
                lang="eng",
                output_type=Output.DICT,
                config="--psm 11",
            )
        lines: list[dict[str, Any]] = []
        for index, raw_text in enumerate(data.get("text") or []):
            text = _clean(raw_text)
            if not text:
                continue
            left = int(data["left"][index])
            top = int(data["top"][index])
            box_width = int(data["width"][index])
            box_height = int(data["height"][index])
            lines.append(
                {
                    "text": text,
                    "x": offset_x + (left + box_width / 2) / scale,
                    "y": offset_y + (top + box_height / 2) / scale,
                    "width": box_width / scale,
                    "height": box_height / scale,
                }
            )
        return lines

    def read_hull_label_lines() -> list[dict[str, Any]]:
        """OCR dark label plaques separately so small hull numbers stay intact."""
        gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
        dark = cv2.inRange(gray, 0, 58)
        dark = cv2.morphologyEx(
            dark,
            cv2.MORPH_CLOSE,
            np.ones((3, 3), np.uint8),
        )
        contours, _ = cv2.findContours(
            dark,
            cv2.RETR_LIST,
            cv2.CHAIN_APPROX_SIMPLE,
        )
        labels: list[dict[str, Any]] = []
        seen: set[tuple[int, int, int, int]] = set()
        for contour in contours:
            x, y, box_w, box_h = cv2.boundingRect(contour)
            if not (28 <= box_w <= 220 and 12 <= box_h <= 48):
                continue
            ratio = box_w / max(1, box_h)
            fill = cv2.contourArea(contour) / max(1, box_w * box_h)
            if not (1.2 <= ratio <= 12) or fill < 0.25:
                continue
            rect_key = (x // 4, y // 4, box_w // 4, box_h // 4)
            if rect_key in seen:
                continue
            crop = image[y : y + box_h, x : x + box_w]
            enlarged = cv2.resize(
                crop,
                None,
                fx=5,
                fy=5,
                interpolation=cv2.INTER_CUBIC,
            )
            enlarged_gray = cv2.cvtColor(enlarged, cv2.COLOR_BGR2GRAY)
            _, binary = cv2.threshold(
                enlarged_gray,
                0,
                255,
                cv2.THRESH_BINARY + cv2.THRESH_OTSU,
            )
            try:
                text = pytesseract.image_to_string(
                    cv2.bitwise_not(binary),
                    lang="eng",
                    config=(
                        "--psm 7 "
                        "-c tessedit_char_whitelist="
                        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-"
                    ),
                )
            except Exception:  # noqa: BLE001
                continue
            match = HULL_NUMBER_PATTERN.search(_clean(text).upper())
            if not match:
                continue
            seen.add(rect_key)
            labels.append(
                {
                    "text": match.group(1).upper(),
                    "x": x + box_w / 2,
                    "y": y + box_h / 2,
                    "width": float(box_w),
                    "height": float(box_h),
                }
            )
        return labels

    ocr_lines = read_ocr_lines(image)
    ocr_lines.extend(read_hull_label_lines())
    # Small painted hull labels are frequently missed by whole-image OCR.
    # Retry enlarged overlapping tiles and merge the detected text lines.
    for offset_y in range(0, height, 700):
        for offset_x in range(0, width, 700):
            crop = image[
                offset_y : min(height, offset_y + 900),
                offset_x : min(width, offset_x + 900),
            ]
            enlarged = cv2.resize(
                crop,
                None,
                fx=2,
                fy=2,
                interpolation=cv2.INTER_CUBIC,
            )
            ocr_lines.extend(
                read_ocr_lines(
                    enlarged,
                    offset_x=offset_x,
                    offset_y=offset_y,
                    scale=2,
                )
            )
    deduplicated_lines: list[dict[str, Any]] = []
    seen_lines: set[tuple[str, int, int]] = set()
    for item in ocr_lines:
        key = (_clean(item["text"]), round(item["x"] / 24), round(item["y"] / 24))
        if key in seen_lines:
            continue
        seen_lines.add(key)
        deduplicated_lines.append(item)
    ocr_lines = deduplicated_lines
    for item in _merge_ocr_lines_by_row(deduplicated_lines):
        key = (_clean(item["text"]), round(item["x"] / 24), round(item["y"] / 24))
        if key in seen_lines:
            continue
        seen_lines.add(key)
        ocr_lines.append(item)
    partial_hull_pattern = re.compile(
        r"\b[A-Z]{1,2}\s*-\s*\d{1,6}\b",
        re.IGNORECASE,
    )
    refined_lines: list[dict[str, Any]] = []
    for item in list(ocr_lines):
        text = _clean(item.get("text"))
        if not partial_hull_pattern.search(text):
            continue
        center_x = float(item["x"])
        center_y = float(item["y"])
        half_width = max(55.0, float(item.get("width") or 20) * 1.2)
        half_height = max(24.0, float(item.get("height") or 10) * 1.9)
        x0 = max(0, int(center_x - half_width))
        y0 = max(0, int(center_y - half_height))
        x1 = min(width, int(center_x + half_width))
        y1 = min(height, int(center_y + half_height))
        crop = image[y0:y1, x0:x1]
        if crop.size == 0:
            continue
        enlarged = cv2.resize(
            crop,
            None,
            fx=8,
            fy=8,
            interpolation=cv2.INTER_CUBIC,
        )
        enlarged_gray = cv2.cvtColor(enlarged, cv2.COLOR_BGR2GRAY)
        _, binary = cv2.threshold(
            enlarged_gray,
            0,
            255,
            cv2.THRESH_BINARY + cv2.THRESH_OTSU,
        )
        refined_matches: list[str] = []
        for psm in (6, 7, 13):
            try:
                refined_text = pytesseract.image_to_string(
                    cv2.bitwise_not(binary),
                    lang="eng",
                    config=(
                        f"--psm {psm} "
                        "-c tessedit_char_whitelist="
                        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-"
                    ),
                )
            except Exception:  # noqa: BLE001
                continue
            refined_matches.extend(_hull_candidates_from_ocr(refined_text))
        if not refined_matches:
            continue
        refined = max(refined_matches, key=len)
        if len(refined) >= len(text):
            refined_lines.append(
                {
                    "text": refined,
                    "x": center_x,
                    "y": center_y,
                    "width": float(item.get("width") or 20),
                    "height": float(item.get("height") or 10),
                }
            )
    for item in refined_lines:
        key = (_clean(item["text"]), round(item["x"] / 24), round(item["y"] / 24))
        if key in seen_lines:
            continue
        seen_lines.add(key)
        ocr_lines.append(item)
    all_ocr_text = " ".join(item["text"] for item in ocr_lines)
    observed_match = re.search(
        r"((?:19|20)\d{2}[-/.]\d{1,2}[-/.]\d{1,2})\s+(\d{1,2}:\d{2})",
        all_ocr_text,
    )
    if observed_match:
        observed_at = (
            observed_match.group(1).replace("/", "-").replace(".", "-")
            + "T"
            + observed_match.group(2)
            + ":00+08:00"
        )
    else:
        observed_at = (
            datetime.now(_timezone(DEFAULT_TIMEZONE))
            .replace(
                second=0,
                microsecond=0,
            )
            .isoformat()
        )

    hsv = cv2.cvtColor(image, cv2.COLOR_BGR2HSV)
    saturated = cv2.inRange(hsv, (0, 70, 55), (179, 255, 255))
    saturated = cv2.morphologyEx(
        saturated,
        cv2.MORPH_CLOSE,
        np.ones((5, 5), np.uint8),
    )
    contours, _ = cv2.findContours(
        saturated,
        cv2.RETR_EXTERNAL,
        cv2.CHAIN_APPROX_SIMPLE,
    )
    rectangles: list[list[float]] = []
    for contour in contours:
        x, y, box_w, box_h = cv2.boundingRect(contour)
        if box_w < 6 or box_h < 3 or box_w * box_h < 40:
            continue
        ratio = max(box_w, box_h) / max(1, min(box_w, box_h))
        if not 1.4 <= ratio <= 30:
            continue
        rectangles.append([float(x), float(y), float(box_w), float(box_h)])
    return extract_image_records_from_ocr(
        filename=filename,
        width=width,
        height=height,
        observed_at=observed_at,
        ocr_lines=ocr_lines,
        rectangles=rectangles,
    )


def _merge_annotated_image_zip(
    filename: str,
    archive: HomogeneousZipArchive,
    results: list[DeterministicParseResult],
) -> DeterministicParseResult:
    records: list[DeterministicRecord] = []
    blocks: list[TextBlock] = []
    warnings: list[dict[str, Any]] = []
    cursor = 0
    for result in results:
        source_file = str(result.metadata.get("source_file") or "")
        warnings.extend(
            {
                **warning,
                "file": source_file,
            }
            for warning in result.warnings
        )
        for record in result.records:
            normalized = replace(
                record,
                record_id=f"image-{len(records) + 1}",
                char_start=cursor,
            )
            records.append(normalized)
            blocks.append(
                TextBlock(
                    start=cursor,
                    end=cursor + len(normalized.sentence),
                    page=1,
                    paragraph=len(blocks) + 1,
                    kind="deterministic",
                )
            )
            cursor += len(normalized.sentence) + 2
    if archive.ignored_files:
        warnings.append(
            {
                "code": "zip_members_ignored",
                "message": (
                    f"ZIP 内跳过 {len(archive.ignored_files)} 个系统文件："
                    + "、".join(archive.ignored_files)
                ),
            }
        )
    return DeterministicParseResult(
        records=records,
        text="\n\n".join(record.sentence for record in records),
        blocks=blocks,
        metadata={
            "parser": DETERMINISTIC_PARSER_VERSION,
            "adapter": "image_annotation_zip",
            "source_label": filename,
            "source_file_count": len(archive.members),
            "image_files": [member.path for member in archive.members],
            "event_count": len(records),
            "warning_count": len(warnings),
            "archive_uncompressed_size": archive.uncompressed_size,
        },
        warnings=warnings,
        media_type="application/zip",
    )


def parse_homogeneous_report_zip(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    archive = expand_homogeneous_zip(
        filename,
        content,
        allowed_groups={"tabular_group", "media_group", "document_group"},
        ignored_names=EXCLUDED_SHOOTING_FILES,
    )
    if archive.data_type_group == "tabular_group":
        entries: list[tuple[str, bytes]] = []
        for member in archive.members:
            if member.file_type == "excel":
                entries.extend(_xlsx_csv_entries(member.filename, member.content))
            else:
                entries.append((member.path, member.content))
        if not entries:
            raise ValueError("ZIP 内没有可识别的射击公告表格")
        result = parse_shooting_bulletin_entries(
            entries,
            source_label=filename,
        )
        warnings = list(result.warnings)
        if archive.ignored_files:
            warnings.append(
                {
                    "code": "zip_members_ignored",
                    "message": (
                        f"ZIP 内跳过 {len(archive.ignored_files)} 个汇总或系统文件："
                        + "、".join(archive.ignored_files)
                    ),
                }
            )
        return DeterministicParseResult(
            records=result.records,
            text=result.text,
            blocks=result.blocks,
            metadata={
                **result.metadata,
                "archive_member_count": len(archive.members),
                "archive_ignored_files": archive.ignored_files,
                "archive_uncompressed_size": archive.uncompressed_size,
            },
            warnings=warnings,
            media_type="application/zip",
            page_count=result.page_count,
        )

    if archive.data_type_group == "document_group":
        from .document import parse_report_file

        parts: list[str] = []
        blocks: list[TextBlock] = []
        warnings: list[dict[str, Any]] = []
        page_offset = 0
        paragraph_offset = 0
        for member in archive.members:
            parsed = parse_report_file(member.path, member.content)
            if parts:
                parts.append("\n\n")
            text_offset = sum(len(part) for part in parts)
            parts.append(parsed.text)
            member_paragraphs = max(
                (block.paragraph for block in parsed.blocks),
                default=0,
            )
            blocks.extend(
                TextBlock(
                    start=block.start + text_offset,
                    end=block.end + text_offset,
                    page=block.page + page_offset,
                    paragraph=block.paragraph + paragraph_offset,
                    kind=block.kind,
                )
                for block in parsed.blocks
            )
            warnings.extend(
                {
                    **warning,
                    "file": str(warning.get("file") or member.path),
                }
                for warning in parsed.warnings
            )
            page_offset += max(1, parsed.page_count)
            paragraph_offset += member_paragraphs + 1
        return DeterministicParseResult(
            records=[],
            text="".join(parts),
            blocks=blocks,
            metadata={
                "adapter": "document_archive",
                "source_file_count": len(archive.members),
                "document_files": [member.path for member in archive.members],
                "archive_ignored_files": archive.ignored_files,
                "archive_uncompressed_size": archive.uncompressed_size,
            },
            warnings=warnings,
            media_type="application/zip",
            page_count=page_offset,
        )

    if any(member.file_type != "image" for member in archive.members):
        raise ValueError("图片 ZIP 中只能包含图片文件")
    results = [
        parse_annotated_image(member.path, member.content) for member in archive.members
    ]
    return _merge_annotated_image_zip(filename, archive, results)


def build_deterministic_bundle(
    chunk: ReportChunkData,
    records: list[DeterministicRecord],
) -> ExtractionBundle:
    mentions: list[ExtractionMention] = []
    relations: list[ExtractionRelation] = []
    events: list[ExtractionEvent] = []
    for record in records:
        record_end = record.char_start + len(record.sentence)
        if record_end <= chunk.char_start or record.char_start >= chunk.char_end:
            continue
        if record.char_start < chunk.char_start or record_end > chunk.char_end:
            continue
        mention_ids: dict[str, str] = {}
        mention_map: dict[str, ExtractionMention] = {}
        for index, spec in enumerate(record.mentions, start=1):
            global_start = record.char_start + spec.offset
            global_end = global_start + len(spec.surface)
            local_start = global_start - chunk.char_start
            local_end = global_end - chunk.char_start
            if local_start < 0 or local_end > len(chunk.text):
                continue
            mention_id = f"{record.record_id}-m{index}"
            evidence = ExtractionEvidence(
                quote=spec.surface,
                char_start=local_start,
                char_end=local_end,
                page_number=None,
                paragraph_number=None,
            )
            mention = ExtractionMention(
                mention_id=mention_id,
                surface=spec.surface,
                candidate_type=spec.entity_type,
                candidate_types=(spec.entity_type,),
                attributes={
                    "normalized": re.sub(r"\s+", "", spec.surface),
                    **spec.attributes,
                },
                evidence=evidence,
                confidence=0.99,
            )
            mentions.append(mention)
            mention_ids[spec.key] = mention_id
            mention_map[spec.key] = mention
        relation_ids: list[str] = []
        for index, spec in enumerate(record.relations, start=1):
            subject = mention_map.get(spec.subject_key)
            obj = mention_map.get(spec.object_key)
            if subject is None or obj is None:
                continue
            relation_id = f"{record.record_id}-r{index}"
            relation_ids.append(relation_id)
            relations.append(
                ExtractionRelation(
                    relation_id=relation_id,
                    subject_mention_id=subject.mention_id,
                    predicate_raw=spec.predicate_raw,
                    object_mention_id=obj.mention_id,
                    time_expression=spec.time_expression,
                    modality="asserted",
                    source_stance="own_assessment",
                    speaker_mention_id=None,
                    roles={},
                    evidence=subject.evidence,
                    confidence=spec.confidence,
                    credibility=0.98,
                    certainty=0.98,
                )
            )
        location_id = mention_ids.get(record.location_key or "")
        participant_ids = tuple(
            mention_ids[key] for key in record.participant_keys if key in mention_ids
        )
        if not participant_ids and not location_id:
            continue
        evidence_mention = next(
            (mention_map[key] for key in record.participant_keys if key in mention_map),
            mention_map.get(record.location_key or ""),
        )
        if evidence_mention is None:
            continue
        events.append(
            ExtractionEvent(
                event_id=f"{record.record_id}-e",
                event_type=record.event_type,
                title=record.title,
                time_expression=record.time_expression,
                location_mention_id=location_id,
                participant_mention_ids=participant_ids,
                relation_ids=tuple(relation_ids),
                attributes={
                    **record.attributes,
                    "event_type": record.event_type,
                    "deterministic": True,
                },
                evidence=evidence_mention.evidence,
                confidence=0.99,
            )
        )
    return ExtractionBundle(
        mentions=mentions,
        relations=relations,
        events=events,
        warnings=[],
    )
