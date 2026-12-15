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
import unicodedata
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time
from hashlib import sha256
from itertools import chain
from pathlib import Path
from typing import Any

from ..homogeneous_zip import HomogeneousZipArchive, expand_homogeneous_zip
from ..config import MAX_TABULAR_ROWS, REPORT_IMAGE_PARSE_WORKERS
from .document import ReportChunkData, TextBlock
from .extractor import (
    ExtractionBundle,
    ExtractionEvent,
    ExtractionEvidence,
    ExtractionMention,
    ExtractionRelation,
)
from .image_ocr import rapidocr_lines

DETERMINISTIC_PARSER_VERSION = "deterministic-adapter-v7"
DEFAULT_TIMEZONE = "Asia/Shanghai"
MAX_DETERMINISTIC_EVENTS = max(
    1,
    min(100_000, int(os.getenv("REPORT_GRAPH_MAX_DETERMINISTIC_EVENTS", "50000"))),
)
MAX_IMAGE_RECTANGLES = 2000
HULL_NUMBER_PATTERN = re.compile(
    r"(?<![A-Z0-9])("
    r"[A-Z]{1,3}[\s._-]+\d{3,5}|"
    r"[A-Z]{1,3}\d{3,5}"
    r")(?![A-Z0-9])",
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
    normalized = unicodedata.normalize("NFKC", str(value or ""))
    normalized = re.sub(r"\([^)]*\)|（[^）]*）", "", normalized)
    return re.sub(r"[^\w\u4e00-\u9fff]+", "", normalized).casefold()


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
    "date": {"date", "日期", "射击日期", "公告日期", "通報日期"},
    "start": {"start", "开始", "开始时间", "起始时间", "開始時間"},
    "end": {"end", "结束", "结束时间", "终止时间", "結束時間"},
    "start_date": {"startdate", "开始日期", "開始日期", "起始日期"},
    "end_date": {"enddate", "结束日期", "結束日期", "终止日期"},
    "cause": {"cause", "碍航原因", "礙航原因", "事由"},
    "category": {"category", "碍航类别", "礙航類別", "类别", "類別"},
    "central": {"central", "区域中心", "區域中心", "中心"},
    "area": {"area", "coords", "限制区域", "限制區域", "区域", "區域"},
    "crs": {"coord", "座标系统", "座標系統", "coordinatesystem", "crs"},
    "height": {"height", "限制高度", "危险空域高度", "危險空域高度"},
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
    normalized_headers = [_normalized_header(header) for header in headers]
    known_aliases = {
        alias for aliases in NORMALIZED_ALIASES.values() for alias in aliases
    }
    for canonical, aliases in NORMALIZED_ALIASES.items():
        exact = next(
            (
                index
                for index, normalized in enumerate(normalized_headers)
                if normalized in aliases
            ),
            None,
        )
        if exact is not None:
            result[canonical] = exact
            continue
        fuzzy = next(
            (
                index
                for index, normalized in enumerate(normalized_headers)
                if normalized
                and normalized not in known_aliases
                and any(alias and alias in normalized for alias in aliases)
            ),
            None,
        )
        if fuzzy is not None:
            result[canonical] = fuzzy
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
    for pattern in (
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%Y/%m/%d",
        "%Y年%m月%d日 %H:%M:%S",
        "%Y年%m月%d日 %H:%M",
        "%Y年%m月%d日",
    ):
        try:
            parsed = datetime.strptime(text, pattern)
        except ValueError:
            continue
        return parsed.replace(tzinfo=_timezone(timezone_name))
    return None


def _decode_tabular_text(content: bytes) -> tuple[str, str]:
    for encoding in ("utf-8-sig", "utf-8", "gb18030", "big5"):
        try:
            return content.decode(encoding), encoding
        except UnicodeDecodeError:
            continue
    return content.decode("utf-8", errors="replace"), "utf-8-replace"


def _detect_csv_delimiter(text: str) -> str:
    sample = "\n".join(text.splitlines()[:40])
    if not sample.strip():
        return ","
    try:
        return csv.Sniffer().sniff(sample, delimiters=",\t;").delimiter
    except csv.Error:
        return ","


def _header_score(columns: dict[str, int]) -> int:
    weights = {
        "date": 5,
        "start_date": 4,
        "end_date": 4,
        "start": 3,
        "end": 3,
        "area": 3,
        "central": 2,
        "unit": 2,
        "announce_no": 2,
        "lon_min": 2,
        "lat_min": 2,
    }
    return sum(weight for key, weight in weights.items() if key in columns)


def _best_header(
    rows: list[list[str]],
) -> tuple[int, list[str], dict[str, int]] | None:
    def temporal_columns_are_supported(
        header_index: int,
        columns: dict[str, int],
    ) -> bool:
        temporal_keys = [
            key
            for key in ("date", "start_date", "end_date", "start", "end")
            if key in columns
        ]
        temporal_indexes = {columns[key] for key in temporal_keys}
        if len(temporal_indexes) == 1 and len(temporal_keys) > 1:
            return False
        if len(temporal_indexes) >= 2:
            return True
        if header_index + 1 >= len(rows):
            return True
        for data_row in rows[header_index + 1 :]:
            for column_index in temporal_indexes:
                if column_index >= len(data_row):
                    continue
                value = _clean(data_row[column_index])
                if _extract_dates(value) or _parse_clock(value)[0] is not None:
                    return True
        return False

    best: tuple[int, list[str], dict[str, int]] | None = None
    best_score = 0
    for index, row in enumerate(rows[:30]):
        direct = _column_map(row)
        direct_score = _header_score(direct)
        candidates = [(direct_score, row, direct)]
        if index > 0 and direct_score > 0:
            parent = rows[index - 1]
            combined = [
                (
                    f"{parent[column].strip()} {current.strip()}".strip()
                    if column < len(parent)
                    and parent[column].strip()
                    and current.strip()
                    and parent[column].strip() != current.strip()
                    else current.strip() or (
                        parent[column].strip() if column < len(parent) else ""
                    )
                )
                for column, current in enumerate(row)
            ]
            combined_columns = _column_map(combined)
            candidates.append(
                (_header_score(combined_columns), combined, combined_columns)
            )
        for score, header_row, columns in candidates:
            if score > best_score and (
                "date" in columns
                or "start_date" in columns
                or "start" in columns
            ) and temporal_columns_are_supported(index, columns):
                best = (index, header_row, columns)
                best_score = score
    return best


def _timezone(name: str):
    try:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        return ZoneInfo(name)
    except (KeyError, ValueError, ZoneInfoNotFoundError):
        return UTC


DATE_PATTERNS = (
    re.compile(r"(?<!\d)((?:19|20)\d{6})(?!\d)"),
    re.compile(r"(?<!\d)((?:19|20)\d{2}[-/.]\d{1,2}[-/.]\d{1,2})(?!\d)"),
    re.compile(r"((?:19|20)\d{2}年\d{1,2}月\d{1,2}日)"),
)
ALL_DATE_TOKEN_PATTERN = re.compile(
    r"(?<!\d)(?:"
    r"(?:19|20)\d{2}[-/.]\d{1,2}[-/.]\d{1,2}"
    r"|(?:19|20)\d{6}"
    r"|(?:19|20)\d{2}年\d{1,2}月\d{1,2}日"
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
                elif "年" in token:
                    item = datetime.strptime(token, "%Y年%m月%d日").date()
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
            elif "年" in token:
                datetime.strptime(token, "%Y年%m月%d日")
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
    range_match = re.search(r"\s*(?:~|～|至|到)\s*", date_text)
    if range_match is not None:
        parts = [
            date_text[: range_match.start()].strip(),
            date_text[range_match.end() :].strip(),
        ]
        start = _parse_datetime(parts[0], timezone_name)
        end = _parse_datetime(parts[1], timezone_name)
        if start is not None:
            if end is None:
                end = start
            if end < start:
                warnings.append(
                    {
                        "code": "end_before_start",
                        "message": (
                            "结束时间早于开始时间，已保留开始时间并拒绝异常结束时间："
                            f"{date_text}"
                        ),
                    }
                )
                end = None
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
                        "开始时间和结束时间没有形成正时长，"
                        "已保留开始时间并拒绝异常结束时间："
                        f"{_format_datetime(start)} 至 {_format_datetime(end)}"
                    ),
                }
            )
            end = None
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
                    f"开始时间和结束时间没有形成正时长，"
                    "已保留开始时间并拒绝异常结束时间："
                    f"{_format_datetime(start)} 至 {_format_datetime(end)}"
                ),
            }
        )
        end = None
    return start, end, warnings


PAIR_PATTERN = re.compile(
    r"(?<!\d)([+-]?(?:1[0-7]\d|180|\d{1,2})(?:\.\d+)?)"
    r"\s*[,，;；\s]\s*"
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
    initial_warnings: Iterable[dict[str, Any]] = (),
    initial_diagnostics: Iterable[dict[str, Any]] = (),
) -> DeterministicParseResult:
    warnings: list[dict[str, Any]] = [dict(item) for item in initial_warnings]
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
    input_diagnostics = [dict(item) for item in initial_diagnostics]
    diagnostics_by_file = {
        str(item.get("file") or ""): item
        for item in input_diagnostics
        if item.get("file")
    }
    for path, content in by_hash.values():
        text, encoding = _decode_tabular_text(content)
        if encoding == "utf-8-replace":
            warnings.append(
                {
                    "code": "file_encoding_error",
                    "message": f"{path} 未能可靠解码，已使用替换字符继续解析。",
                }
            )
        delimiter = _detect_csv_delimiter(text)
        reader = csv.reader(io.StringIO(text), delimiter=delimiter)
        preview: list[list[str]] = []
        for row in reader:
            preview.append(row)
            if len(preview) >= 30:
                break
        if not preview:
            continue
        selected_header = _best_header(preview)
        if selected_header is None:
            warnings.append(
                {
                    "code": "unknown_header",
                    "message": f"{path} 表头无法识别，已跳过。",
                }
            )
            continue
        header_index, header_row, columns = selected_header
        diagnostic = diagnostics_by_file.get(path)
        if diagnostic is None:
            diagnostic = {"file": path, "sheet_type": "data"}
            input_diagnostics.append(diagnostic)
            diagnostics_by_file[path] = diagnostic
        diagnostic.update(
            {
                "encoding": encoding,
                "delimiter": delimiter,
                "header_row": header_index + 1,
                "header_fields": sorted(columns),
                "recognized_column_count": len(set(columns.values())),
                "processed_rows": 0,
                "empty_rows": 0,
                "rows_without_temporal_value": 0,
                "carried_forward_values": 0,
                "truncated": False,
            }
        )
        if not {"date", "start", "end"} & set(columns):
            warnings.append(
                {
                    "code": "unknown_header",
                    "message": f"{path} 表头缺少日期或起止时间，已跳过。",
                }
            )
            continue
        data_rows = chain(preview[header_index + 1 :], reader)
        carried_columns = {
            columns[key]
            for key in (
                "announce",
                "announce_no",
                "unit",
                "date",
                "start_date",
                "end_date",
                "area",
                "central",
                "height",
            )
            if key in columns
        }
        carried_values: dict[int, str] = {}
        for row_number, row in enumerate(data_rows, start=header_index + 2):
            if not any(_clean(cell) for cell in row):
                diagnostic["empty_rows"] += 1
                continue
            row = list(row)
            for column_index in carried_columns:
                if column_index >= len(row):
                    continue
                value = _clean(row[column_index])
                if value:
                    carried_values[column_index] = value
                elif column_index in carried_values:
                    row[column_index] = carried_values[column_index]
                    diagnostic["carried_forward_values"] += 1
            row_count += 1
            diagnostic["processed_rows"] += 1
            if row_count > MAX_TABULAR_ROWS:
                warnings.append(
                    {
                        "code": "tabular_row_limit",
                        "file": path,
                        "message": (
                            f"表格超过 {MAX_TABULAR_ROWS} 行，后续行未处理。"
                        ),
                    }
                )
                diagnostic["truncated"] = True
                break
            start, end, row_warnings = _time_range(
                row,
                columns,
                timezone_name,
            )
            temporal_interval_invalid = any(
                item.get("code") in {"end_before_start", "non_positive_duration"}
                for item in row_warnings
            )
            start_clock, _ = _parse_clock(_get(row, columns, "start"))
            end_clock, _ = _parse_clock(_get(row, columns, "end"))
            temporal_precision = (
                "minute"
                if start_clock
                and end_clock
                and end_clock > start_clock
                and not temporal_interval_invalid
                else "day"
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
                diagnostic["rows_without_temporal_value"] += 1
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
            if re.search(r"(?:~|～|至|到)", _get(row, columns, "date")) is None:
                dates = _extract_dates(_get(row, columns, "date"))
                if len(dates) > 1:
                    for selected in dates:
                        expanded_start = datetime.combine(
                            selected,
                            start_clock or time.min,
                            tzinfo=_timezone(timezone_name),
                        )
                        expanded_end = None
                        if not (
                            start_clock is not None
                            and end_clock is not None
                            and end_clock <= start_clock
                        ):
                            expanded_end = datetime.combine(
                                selected,
                                end_clock or time(23, 59, 59),
                                tzinfo=_timezone(timezone_name),
                            )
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
                                "raw_area": area_raw,
                                "start": expanded_start,
                                "end": expanded_end,
                                "raw_time": raw_time,
                                "time_precision": temporal_precision,
                                "time_assumptions": [
                                    item["code"] for item in row_warnings
                                ],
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
                    "raw_area": area_raw,
                    "start": start,
                    "end": end,
                    "raw_time": raw_time,
                    "time_precision": temporal_precision,
                    "time_assumptions": [
                        item["code"] for item in row_warnings
                    ],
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
            "time_precision": item.get("time_precision", "minute"),
            "time_assumptions": item.get("time_assumptions", []),
            "event_fingerprint": item["fingerprint"],
            "revision_sequence": item.get("revision_sequence", 1),
            "supersedes_event_fingerprint": item.get("supersedes", ""),
            **geometry,
            "field_evidence": {
                "notice_number": {
                    "raw_value": item["announce_no"],
                    "normalized_value": item["announce_no"],
                    "source": f"{item['file']}#row:{item['row']}",
                    "confidence": 0.98,
                    "warnings": [],
                },
                "time": {
                    "raw_value": item["raw_time"],
                    "normalized_value": {
                        "start": item["start"].isoformat(),
                        "end": item["end"].isoformat() if item["end"] else "",
                    },
                    "source": f"{item['file']}#row:{item['row']}",
                    "confidence": 0.95
                    if item.get("time_precision") == "minute"
                    else 0.7,
                    "warnings": item.get("time_assumptions", []),
                },
                "area": {
                    "raw_value": item["raw_area"],
                    "normalized_value": _wkt(geometry) if geometry else "",
                    "source": f"{item['file']}#row:{item['row']}",
                    "confidence": 0.95 if geometry else 0.0,
                    "warnings": [] if geometry else ["area_unresolved"],
                },
            },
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
        "input_diagnostics": input_diagnostics,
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


def _excel_cell_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ", timespec="seconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat(timespec="seconds")
    return str(value)


def _xlsx_csv_entries_with_diagnostics(
    filename: str,
    content: bytes,
) -> tuple[
    list[tuple[str, bytes]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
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
    warnings: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    for sheet in workbook.worksheets:
        if sheet.sheet_state != "visible":
            warnings.append(
                {
                    "code": "sheet_hidden",
                    "message": f"{filename}#{sheet.title} 为隐藏工作表，已跳过。",
                }
            )
            continue
        rows_iter = (
            [_excel_cell_text(value) for value in row]
            for row in sheet.iter_rows(values_only=True)
        )
        preview: list[list[str]] = []
        for row in rows_iter:
            preview.append(row)
            if len(preview) >= 30:
                break
        selected_header = _best_header(preview)
        if selected_header is None:
            nonempty_rows = [
                row for row in preview if any(_clean(value) for value in row)
            ]
            reference_like = bool(nonempty_rows) and len(nonempty_rows) <= 40 and (
                sum(
                    1
                    for row in nonempty_rows
                    if sum(1 for value in row if _clean(value)) <= 3
                )
                >= max(1, math.ceil(len(nonempty_rows) * 0.7))
            )
            diagnostics.append(
                {
                    "file": f"{filename}#{sheet.title}",
                    "sheet": sheet.title,
                    "sheet_type": "reference" if reference_like else "invalid",
                    "processed_rows": 0,
                    "skip_reason": (
                        "no_supported_temporal_table"
                        if reference_like
                        else "header_not_recognized"
                    ),
                }
            )
            if not reference_like:
                warnings.append(
                    {
                        "code": "sheet_header_missing",
                        "message": (
                            f"{filename}#{sheet.title} 未找到可识别的射击公告表头。"
                        ),
                    }
                )
            continue
        header_index, header_row, columns = selected_header
        carried_columns = {
            columns[key]
            for key in (
                "announce",
                "announce_no",
                "unit",
                "date",
                "start_date",
                "end_date",
                "area",
                "central",
                "height",
            )
            if key in columns
        }
        carried_values: dict[int, str] = {}
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(header_row)
        exported_rows = 0
        carried_forward_values = 0
        for row in chain(preview[header_index + 1 :], rows_iter):
            if not any(_clean(value) for value in row):
                continue
            row = list(row)
            for column_index in carried_columns:
                if column_index >= len(row):
                    continue
                value = _clean(row[column_index])
                if value:
                    carried_values[column_index] = value
                elif column_index in carried_values:
                    row[column_index] = carried_values[column_index]
                    carried_forward_values += 1
            writer.writerow([_clean(value) for value in row])
            exported_rows += 1
            if exported_rows >= MAX_TABULAR_ROWS:
                warnings.append(
                    {
                        "code": "sheet_row_limit",
                        "message": (
                            f"{filename}#{sheet.title} 超过 "
                            f"{MAX_TABULAR_ROWS} 行，后续未处理。"
                        ),
                    }
                )
                break
        entries.append(
            (
                f"{filename}#{sheet.title}.csv",
                buffer.getvalue().encode("utf-8-sig"),
            )
        )
        diagnostics.append(
            {
                "file": f"{filename}#{sheet.title}.csv",
                "sheet": sheet.title,
                "sheet_type": "data",
                "header_row": header_index + 1,
                "header_fields": sorted(columns),
                "recognized_column_count": len(set(columns.values())),
                "exported_rows": exported_rows,
                "carried_forward_values": carried_forward_values,
            }
        )
    if not entries:
        raise ValueError("Excel 中未找到可识别的射击公告表头")
    return entries, warnings, diagnostics


def _xlsx_csv_entries_with_warnings(
    filename: str,
    content: bytes,
) -> tuple[list[tuple[str, bytes]], list[dict[str, Any]]]:
    entries, warnings, _ = _xlsx_csv_entries_with_diagnostics(filename, content)
    return entries, warnings


def _xlsx_csv_entries(
    filename: str,
    content: bytes,
) -> list[tuple[str, bytes]]:
    return _xlsx_csv_entries_with_warnings(filename, content)[0]


def parse_shooting_bulletin_xlsx(
    filename: str,
    content: bytes,
) -> DeterministicParseResult:
    entries, conversion_warnings, conversion_diagnostics = (
        _xlsx_csv_entries_with_diagnostics(
            filename,
            content,
        )
    )
    return parse_shooting_bulletin_entries(
        entries,
        source_label=filename,
        initial_warnings=conversion_warnings,
        initial_diagnostics=conversion_diagnostics,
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
    conversion_warnings: list[dict[str, Any]] = []
    conversion_diagnostics: list[dict[str, Any]] = []
    for member in archive.members:
        if member.file_type == "excel":
            sheet_entries, sheet_warnings, sheet_diagnostics = (
                _xlsx_csv_entries_with_diagnostics(
                    member.filename,
                    member.content,
                )
            )
            entries.extend(sheet_entries)
            conversion_warnings.extend(sheet_warnings)
            conversion_diagnostics.extend(sheet_diagnostics)
        else:
            entries.append((member.path, member.content))
    result = parse_shooting_bulletin_entries(
        entries,
        source_label=filename,
        initial_warnings=conversion_warnings,
        initial_diagnostics=conversion_diagnostics,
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


def _canonical_hull(value: Any) -> str:
    text = _clean(value).upper()
    # Whole-page OCR can concatenate a dense interface row into one long noisy
    # string. A hull number embedded in that noise is not a reliable label.
    if not text or len(text) > 64:
        return ""
    match = HULL_NUMBER_PATTERN.search(text)
    if match is None:
        return ""
    if re.match(r"[-/.]\d{1,2}[-/.]\d{1,2}", text[match.end() :]):
        return ""
    hull_match = re.fullmatch(
        r"([A-Z]{1,3})[\s._-]*(\d{3,5})",
        match.group(1),
    )
    if hull_match is None:
        return ""
    return f"{hull_match.group(1)}-{hull_match.group(2)}"


def _format_image_time(
    year: int,
    month: int,
    day: int,
    hour: int | None = None,
    minute: int | None = None,
    second: int | None = None,
    *,
    timezone_name: str = DEFAULT_TIMEZONE,
) -> tuple[str, str]:
    try:
        parsed = datetime(
            year,
            month,
            day,
            hour or 0,
            minute or 0,
            second or 0,
            tzinfo=_timezone(timezone_name),
        )
    except ValueError:
        return "", ""
    precision = "day" if hour is None or minute is None else (
        "second" if second is not None else "minute"
    )
    return parsed.isoformat(timespec="seconds"), precision


_IMAGE_DATE_PATTERN = re.compile(
    r"(?<!\d)((?:19|20)\d{2})[\s年./_-]+"
    r"(\d{1,2})[\s月./_-]+"
    r"(\d{1,2})(?:日)?"
)
_IMAGE_TIME_PATTERN = re.compile(
    r"(?<!\d)([01]?\d|2[0-3])\s*[:：]\s*([0-5]\d)"
    r"(?:\s*[:：]\s*([0-5]\d))?(?!\d)"
)
_IMAGE_COMPACT_DATETIME_PATTERN = re.compile(
    r"(?<!\d)((?:19|20)\d{2})(\d{2})(\d{2})"
    r"(?:[T\s_/-]*(\d{2})(\d{2})(\d{2})?)?(?!\d)"
)


def _image_time_from_text(value: str) -> tuple[str, str]:
    text = _clean(value)
    if not text:
        return "", ""
    date_match = _IMAGE_DATE_PATTERN.search(text)
    time_match = _IMAGE_TIME_PATTERN.search(text)
    if date_match is None:
        compact = _IMAGE_COMPACT_DATETIME_PATTERN.search(text)
        if compact is None:
            return "", ""
        year, month, day, hour, minute, second = compact.groups()
        return _format_image_time(
            int(year),
            int(month),
            int(day),
            int(hour) if hour is not None else None,
            int(minute) if minute is not None else None,
            int(second) if second is not None else None,
        )
    year, month, day = (int(item) for item in date_match.groups())
    if time_match is None:
        return _format_image_time(year, month, day)
    hour, minute, second = time_match.groups()
    return _format_image_time(
        year,
        month,
        day,
        int(hour),
        int(minute),
        int(second) if second is not None else None,
    )


def _image_exif_time(content: bytes) -> tuple[str, str]:
    try:
        from PIL import Image

        with Image.open(io.BytesIO(content)) as image:
            exif = image.getexif()
            for tag in (36867, 36868, 306):
                raw_value = exif.get(tag)
                if not raw_value:
                    continue
                parsed = datetime.strptime(
                    str(raw_value).strip(),
                    "%Y:%m:%d %H:%M:%S",
                )
                return _format_image_time(
                    parsed.year,
                    parsed.month,
                    parsed.day,
                    parsed.hour,
                    parsed.minute,
                    parsed.second,
                )
    except Exception:
        return "", ""
    return "", ""


def _rectangle_edge_distance(
    rectangle: list[float],
    point_x: float,
    point_y: float,
) -> float:
    left, top, box_width, box_height = rectangle
    right = left + box_width
    bottom = top + box_height
    delta_x = max(left - point_x, 0.0, point_x - right)
    delta_y = max(top - point_y, 0.0, point_y - bottom)
    return math.hypot(delta_x, delta_y)


def _rectangle_projection_score(
    rectangle: list[float],
    point_x: float,
    point_y: float,
) -> float:
    left, top, box_width, box_height = rectangle
    right = left + box_width
    bottom = top + box_height
    horizontal_margin = max(20.0, box_width * 0.35)
    vertical_margin = max(18.0, box_height * 1.8)
    horizontal = left - horizontal_margin <= point_x <= right + horizontal_margin
    vertical = top - vertical_margin <= point_y <= bottom + vertical_margin
    if horizontal and vertical:
        return 1.0
    if horizontal or vertical:
        return 0.5
    return 0.0


def _rectangle_candidate_score(
    rectangle: list[float],
    line: dict[str, Any],
    hull: str,
) -> dict[str, float]:
    point_x = float(line["x"])
    point_y = float(line["y"])
    left, top, box_width, box_height = rectangle
    center_x = left + box_width / 2
    center_y = top + box_height / 2
    edge_distance = _rectangle_edge_distance(rectangle, point_x, point_y)
    center_distance = math.hypot(point_x - center_x, point_y - center_y)
    diagonal = math.hypot(box_width, box_height)
    normalized_edge_distance = edge_distance / max(30.0, diagonal)
    edge_score = math.exp(
        -edge_distance / max(30.0, max(box_width, box_height) * 1.4)
    )
    center_score = math.exp(
        -center_distance / max(80.0, diagonal * 1.1)
    )
    projection_score = _rectangle_projection_score(rectangle, point_x, point_y)
    geometry_eligible = (
        normalized_edge_distance <= 1.25
        and edge_distance <= max(180.0, diagonal * 1.35)
    ) or center_distance <= max(180.0, diagonal)
    digits = hull.partition("-")[2]
    completeness = 1.0 if len(digits) == 4 else (
        0.82 if len(digits) in {3, 5} else 0.55
    )
    try:
        ocr_confidence = max(0.0, min(1.0, float(line.get("score") or 0.6)))
    except (TypeError, ValueError):
        ocr_confidence = 0.6
    score = (
        0.28 * edge_score
        + 0.22 * center_score
        + 0.24 * projection_score
        + 0.16 * completeness
        + 0.10 * ocr_confidence
    )
    return {
        "score": round(score, 6),
        "edge_distance": round(edge_distance, 3),
        "center_distance": round(center_distance, 3),
        "normalized_edge_distance": round(normalized_edge_distance, 6),
        "projection": projection_score,
        "completeness": completeness,
        "ocr_confidence": round(ocr_confidence, 6),
        "geometry_eligible": 1.0 if geometry_eligible else 0.0,
    }


def extract_image_records_from_ocr(
    *,
    filename: str,
    width: int,
    height: int,
    observed_at: str,
    ocr_lines: list[dict[str, Any]],
    rectangles: list[list[float]],
    observed_at_precision: str = "",
    observed_at_source: str = "",
    review_rectangle_indexes: Iterable[int] | None = None,
    extra_warnings: Iterable[dict[str, Any]] = (),
    extra_metadata: dict[str, Any] | None = None,
) -> DeterministicParseResult:
    warnings: list[dict[str, Any]] = [dict(item) for item in extra_warnings]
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
    port_name_pattern = re.compile(
        r"([\u4e00-\u9fff]{2,10}(?:军港|港区|港口|港|基地))"
    )
    detected_port_names: list[str] = []
    for item in ocr_lines:
        detected_port_names.extend(port_name_pattern.findall(item["text"]))
    detected_port_names = list(dict.fromkeys(detected_port_names))
    global_port_name = (
        max(
            detected_port_names,
            key=lambda name: sum(
                name in item["text"] for item in ocr_lines
            ),
        )
        if detected_port_names
        else ""
    )
    normalized_ocr_lines: list[dict[str, Any]] = []
    for item in ocr_lines:
        text = _clean(item.get("text"))
        if not text:
            continue
        try:
            line = {
                **item,
                "text": text,
                "x": float(item["x"]),
                "y": float(item["y"]),
                "width": max(1.0, float(item.get("width") or 20)),
                "height": max(1.0, float(item.get("height") or 10)),
                "score": float(item.get("score") or 0.6),
                "source": str(item.get("source") or "tesseract"),
            }
        except (KeyError, TypeError, ValueError):
            continue
        normalized_ocr_lines.append(line)
    ocr_lines = normalized_ocr_lines

    location_lines = [item for item in ocr_lines if global_port_name and global_port_name in item["text"]]
    location_lines.extend(
        item
        for item in ocr_lines
        if any(marker in str(item.get("text") or "") for marker in location_markers)
        and item not in location_lines
    )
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
    had_rectangles = bool(rectangles)
    hull_lines: list[tuple[dict[str, Any], str]] = []
    for item in ocr_lines:
        hull = _canonical_hull(item.get("text"))
        if hull:
            hull_lines.append((item, hull))
    truncated_lines: set[int] = set()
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
                truncated_lines.add(id(item))
                break
    hull_candidates: list[dict[str, Any]] = []
    candidate_hulls: set[str] = set()

    def source_priority(line: dict[str, Any]) -> int:
        source = str(line.get("source") or "tesseract")
        if source == "rapidocr_tile":
            return 4
        if source in {"rapidocr", "tesseract_label"}:
            return 3
        if source in {"tesseract", "tesseract_preprocessed", "tesseract_tile"}:
            return 2
        return 1

    def label_quality(
        entry: tuple[dict[str, Any], str],
    ) -> tuple[int, float, float]:
        line, hull = entry
        prefix, _, digits = hull.partition("-")
        completeness = (
            1.0
            if len(prefix) == 1 and len(digits) == 4
            else 0.82
            if len(digits) in {3, 5}
            else 0.55
        )
        return (
            source_priority(line),
            completeness,
            float(line.get("score") or 0.0),
        )

    for line, hull in sorted(
        hull_lines,
        key=lambda entry: (
            -label_quality(entry)[0],
            -label_quality(entry)[1],
            -label_quality(entry)[2],
            -len(entry[1]),
            round(float(entry[0]["y"]) / 10),
            round(float(entry[0]["x"]) / 10),
        ),
    ):
        if id(line) in truncated_lines:
            continue
        # Re-reading overlapping OCR views can surface the same hull at
        # slightly different coordinates. Keep the highest-scoring instance so
        # one label cannot compete with itself or be assigned to two boxes.
        if hull in candidate_hulls:
            continue
        current_priority, current_completeness, _ = label_quality((line, hull))
        duplicate_from_better_source = any(
            math.hypot(
                float(existing["line"]["x"]) - float(line["x"]),
                float(existing["line"]["y"]) - float(line["y"]),
            )
            <= 30
            and source_priority(existing["line"]) > current_priority
            and label_quality((existing["line"], existing["hull"]))[1]
            >= current_completeness
            for existing in hull_candidates
        )
        if duplicate_from_better_source:
            continue
        candidate_hulls.add(hull)
        hull_candidates.append({"line": line, "hull": hull})

    assignments: list[tuple[int, int, dict[str, float]]] = []
    ambiguous_rectangles: dict[int, list[dict[str, Any]]] = {}
    association_candidate_count = 0
    association_candidate_rectangles: set[int] = set()
    spatially_supported_candidate_indexes: set[int] = set()
    if had_rectangles:
        scored_pairs: list[
            tuple[float, int, int, dict[str, float]]
        ] = []
        for rectangle_index, rectangle in enumerate(rectangles):
            for candidate_index, candidate in enumerate(hull_candidates):
                evidence = _rectangle_candidate_score(
                    rectangle,
                    candidate["line"],
                    candidate["hull"],
                )
                if (
                    evidence["score"] >= 0.34
                    and evidence["geometry_eligible"] > 0
                ):
                    scored_pairs.append(
                        (evidence["score"], rectangle_index, candidate_index, evidence)
                    )
                    association_candidate_count += 1
                    association_candidate_rectangles.add(rectangle_index)
                    spatially_supported_candidate_indexes.add(candidate_index)
        scored_pairs.sort(reverse=True)
        used_rectangles: set[int] = set()
        used_candidates: set[int] = set()
        for score, rectangle_index, candidate_index, evidence in scored_pairs:
            if (
                rectangle_index in used_rectangles
                or candidate_index in used_candidates
            ):
                continue
            same_rectangle = [
                item
                for item in scored_pairs
                if item[1] == rectangle_index and item[0] >= 0.34
            ]
            candidate_margin = (
                same_rectangle[0][0] - same_rectangle[1][0]
                if len(same_rectangle) > 1
                else 1.0
            )
            required_margin = 0.075 if score < 0.62 else 0.05
            if score >= 0.42 and candidate_margin < required_margin:
                ambiguous_rectangles[rectangle_index] = [
                    {
                        "hull": hull_candidates[item[2]]["hull"],
                        "score": round(item[0], 6),
                        "source": hull_candidates[item[2]]["line"].get("source"),
                    }
                    for item in same_rectangle[:4]
                ]
                used_rectangles.add(rectangle_index)
                continue
            if score >= 0.42:
                assignments.append(
                    (
                        rectangle_index,
                        candidate_index,
                        {
                            **evidence,
                            "candidate_margin": round(candidate_margin, 6),
                            "runner_up": (
                                {
                                    "hull": hull_candidates[
                                        same_rectangle[1][2]
                                    ]["hull"],
                                    "score": round(same_rectangle[1][0], 6),
                                }
                                if len(same_rectangle) > 1
                                else None
                            ),
                        },
                    )
                )
            used_rectangles.add(rectangle_index)
            if score >= 0.42:
                used_candidates.add(candidate_index)

    reliable_targets: list[dict[str, Any]] = []
    for rectangle_index, candidate_index, evidence in assignments:
        candidate = hull_candidates[candidate_index]
        reliable_targets.append(
            {
                "line": candidate["line"],
                "hull": candidate["hull"],
                "rectangle": rectangles[rectangle_index],
                "rectangle_index": rectangle_index,
                "association": evidence,
            }
        )
    if not had_rectangles:
        for candidate in hull_candidates:
            line = candidate["line"]
            reliable_targets.append(
                {
                    "line": line,
                    "hull": candidate["hull"],
                    "rectangle": [
                        float(line["x"]),
                        float(line["y"]),
                        float(line["width"]),
                        float(line["height"]),
                    ],
                    "rectangle_index": None,
                    "association": {
                        "score": 0.6,
                        "edge_distance": 0.0,
                        "center_distance": 0.0,
                        "projection": 1.0,
                        "completeness": 1.0,
                        "ocr_confidence": float(line.get("score") or 0.6),
                    },
                }
            )

    unrecognized_targets: list[dict[str, Any]] = []
    assigned_rectangles = {
        int(target["rectangle_index"])
        for target in reliable_targets
        if target["rectangle_index"] is not None
    }
    reviewed_rectangles = (
        None
        if review_rectangle_indexes is None
        else {int(item) for item in review_rectangle_indexes}
    )
    geometric_noise_rectangle_count = 0
    text_only_rectangle_count = 0
    for rectangle_index, rectangle in enumerate(rectangles):
        if (
            reviewed_rectangles is not None
            and rectangle_index not in reviewed_rectangles
        ):
            continue
        if rectangle_index in assigned_rectangles:
            continue
        if reviewed_rectangles is not None and not ambiguous_rectangles.get(
            rectangle_index
        ):
            left, top, box_width, box_height = rectangle
            right = left + box_width
            bottom = top + box_height
            contains_non_hull_text = any(
                not _canonical_hull(item.get("text"))
                and left <= float(item["x"]) <= right
                and top <= float(item["y"]) <= bottom
                and float(item["width"]) <= max(20.0, box_width * 1.15)
                and float(item["height"]) <= max(12.0, box_height * 1.8)
                for item in ocr_lines
            )
            if contains_non_hull_text:
                text_only_rectangle_count += 1
                continue
        if reviewed_rectangles is not None and hull_candidates:
            best_review_score = max(
                _rectangle_candidate_score(
                    rectangle,
                    candidate["line"],
                    candidate["hull"],
                )["score"]
                for candidate in hull_candidates
            )
            if best_review_score < 0.24:
                geometric_noise_rectangle_count += 1
                continue
        ambiguous_candidates = ambiguous_rectangles.get(rectangle_index, [])
        unrecognized_targets.append(
            {
                "bbox_px": [round(float(item), 1) for item in rectangle],
                "reason": (
                    "舰号候选冲突，无法可靠确定"
                    if ambiguous_candidates
                    else "未找到可靠舰号"
                ),
                "candidates": ambiguous_candidates,
                "candidate_margin": (
                    round(
                        ambiguous_candidates[0]["score"]
                        - ambiguous_candidates[1]["score"],
                        6,
                    )
                    if len(ambiguous_candidates) > 1
                    else None
                ),
            }
        )

    for target in reliable_targets:
        line = target["line"]
        hull = target["hull"]
        if hull in seen_hulls:
            continue
        seen_hulls.add(hull)
        x = float(line["x"])
        y = float(line["y"])
        box_x, box_y, box_w, box_h = (
            float(item) for item in target["rectangle"]
        )
        if had_rectangles and target["rectangle_index"] not in assigned_rectangles:
            continue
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
        location = location or global_port_name
        if activity == "状态待确认" and location:
            activity = (
                "维修"
                if "修船" in location
                else "航行"
                if "航道" in location
                else "待命驻泊"
            )
        sentence = (
            f"{hull} 位于{location}，执行{activity}。"
            if location
            else f"{hull} 执行{activity}。"
        )
        if observed_at:
            sentence = f"{observed_at} {sentence}"
        shifts = [("ship", hull, "Equipment", sentence.find(hull))]
        if location:
            shifts.append(
                ("location", location, "Location", sentence.find(location))
            )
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
        relations: tuple[RelationSpec, ...] = ()
        if location:
            predicate = (
                "驻泊"
                if activity
                in {"靠泊", "靠泊补给", "待命驻泊", "锚泊待命", "编队待命"}
                else "位于"
            )
            relations = (
                RelationSpec(
                    subject_key="ship",
                    predicate_raw=predicate,
                    object_key="location",
                    offset=min(item.offset for item in mentions if item.offset >= 0),
                    time_expression=observed_at,
                ),
            )
        record = DeterministicRecord(
            record_id=f"image-{len(records) + 1}",
            sentence=sentence,
            char_start=cursor,
            event_type="舰船行动",
            title=f"{hull} {activity}",
            time_expression=observed_at,
            location_key="location" if location else None,
            participant_keys=("ship",),
            mentions=mentions,
            relations=relations,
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
                "ocr_source": str(line.get("source") or "tesseract"),
                "ocr_confidence": round(float(line.get("score") or 0.6), 6),
                "association_score": target["association"]["score"],
                "association_evidence": target["association"],
                "time_precision": observed_at_precision or (
                    "day"
                    if observed_at and len(observed_at) == 10
                    else "minute"
                    if observed_at
                    else ""
                ),
                "time_assumptions": [] if observed_at else ["observed_at_missing"],
                "field_evidence": {
                    "ship": {
                        "raw_value": _clean(line.get("text")),
                        "normalized_value": hull,
                        "source": "rapidocr"
                        if line.get("source") == "rapidocr"
                        else "tesseract",
                        "confidence": float(line.get("score") or 0.6),
                        "warnings": [],
                    },
                    "ship_class": {
                        "raw_value": context,
                        "normalized_value": ship_class,
                        "source": "ocr_context",
                        "confidence": 0.75 if ship_class != "未分类舰船" else 0.3,
                        "warnings": []
                        if ship_class != "未分类舰船"
                        else ["ship_class_unknown"],
                    },
                    "activity": {
                        "raw_value": context,
                        "normalized_value": activity,
                        "source": "ocr_context",
                        "confidence": 0.75
                        if activity != "状态待确认"
                        else 0.3,
                        "warnings": []
                        if activity != "状态待确认"
                        else ["activity_unconfirmed"],
                    },
                    "location": {
                        "raw_value": context,
                        "normalized_value": location,
                        "source": "ocr_context",
                        "confidence": 0.75
                        if location
                        else 0.3,
                        "warnings": []
                        if location
                        else ["location_unresolved"],
                    },
                    "observed_at": {
                        "raw_value": observed_at,
                        "normalized_value": observed_at,
                        "source": observed_at_source or "input",
                        "confidence": 0.95 if observed_at else 0.0,
                        "warnings": []
                        if observed_at
                        else ["image_observed_at_missing"],
                    },
                },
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
    ambiguous_unresolved_targets = sum(
        1 for target in unrecognized_targets if target.get("candidates")
    )
    if (
        not records
        and ambiguous_unresolved_targets > 0
    ):
        warnings.append(
            {
                "code": "image_targets_unresolved",
                "message": (
                    f"检测到 {ambiguous_unresolved_targets} 个目标框存在舰号冲突，"
                    "无法唯一确认，已保留为待复核目标。"
                ),
            }
        )
    text = "\n\n".join(record.sentence for record in records)
    assigned_candidate_indexes = {
        candidate_index for _, candidate_index, _ in assignments
    }
    visible_hull_candidates = [
        candidate
        for index, candidate in enumerate(hull_candidates)
        if not had_rectangles
        or (
            index in spatially_supported_candidate_indexes
            and (
                index in assigned_candidate_indexes
                or not any(
                    math.hypot(
                        float(candidate["line"]["x"])
                        - float(hull_candidates[assigned_index]["line"]["x"]),
                        float(candidate["line"]["y"])
                        - float(hull_candidates[assigned_index]["line"]["y"]),
                    )
                    <= 30
                    for assigned_index in assigned_candidate_indexes
                )
            )
        )
    ]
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
            **(extra_metadata or {}),
            "adapter": "image_annotation",
            "source_file": filename,
            "image_width": width,
            "image_height": height,
            "rectangle_count": len(rectangles),
            "ocr_line_count": len(ocr_lines),
            "ocr_source_counts": {
                source: sum(
                    1 for item in ocr_lines if item.get("source") == source
                )
                for source in sorted(
                    {str(item.get("source") or "tesseract") for item in ocr_lines}
                )
            },
            "hull_candidate_count": len(visible_hull_candidates),
            "hull_candidates": [
                {
                    "hull": candidate["hull"],
                    "raw_text": _clean(candidate["line"].get("text"))[:120],
                    "x": round(float(candidate["line"]["x"]), 1),
                    "y": round(float(candidate["line"]["y"]), 1),
                    "score": round(
                        float(candidate["line"].get("score") or 0.0),
                        6,
                    ),
                    "source": str(candidate["line"].get("source") or ""),
                }
                for candidate in visible_hull_candidates[:100]
            ],
            "association_candidate_count": association_candidate_count,
            "association_candidate_rectangle_count": len(
                association_candidate_rectangles
            ),
            "review_rectangle_count": len(reviewed_rectangles or ())
            if reviewed_rectangles is not None
            else len(rectangles),
            "geometric_noise_rectangle_count": geometric_noise_rectangle_count,
            "text_only_rectangle_count": text_only_rectangle_count,
            "event_count": len(records),
            "recognized_target_count": len(records),
            "unrecognized_target_count": len(unrecognized_targets),
            "ambiguous_unresolved_target_count": ambiguous_unresolved_targets,
            "unrecognized_targets": unrecognized_targets,
            "observed_at": observed_at,
            "observed_at_precision": observed_at_precision,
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
        previous_right = max(
            float(value["x"]) + max(1.0, float(value.get("width") or 1.0)) / 2
            for value in current
        )
        current_left = (
            float(item["x"]) - max(1.0, float(item.get("width") or 1.0)) / 2
        )
        horizontal_gap = current_left - previous_right
        merged_text = "".join(
            str(value.get("text") or "") for value in (*current, item)
        )
        next_items = (*current, item)
        next_left = min(
            float(value["x"])
            - max(1.0, float(value.get("width") or 1.0)) / 2
            for value in next_items
        )
        next_right = max(
            float(value["x"])
            + max(1.0, float(value.get("width") or 1.0)) / 2
            for value in next_items
        )
        if abs(float(item["y"]) - current_y) <= max(
            10.0, current_height * 0.8
        ) and horizontal_gap <= max(
            18.0, current_height * 1.8
        ) and next_right - next_left <= max(
            240.0, current_height * 16
        ) and len(merged_text) <= 48 and len(current) < 6:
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
                "score": max(float(item.get("score") or 0.6) for item in ordered_row),
                "source": "ocr_row_merge",
            }
        )
    return merged


def _hull_candidates_from_ocr(
    text: str,
) -> list[str]:
    normalized = _clean(text).upper()
    if not normalized or len(normalized) > 64:
        return []
    candidates = [
        candidate
        for match in HULL_NUMBER_PATTERN.finditer(normalized)
        if not re.match(r"[-/.]\d{1,2}[-/.]\d{1,2}", normalized[match.end() :])
        and (candidate := _canonical_hull(match.group(1)))
    ]
    for match in re.finditer(r"\b[5$]\s*-\s*(\d{4})\b", normalized):
        candidates.append(f"S-{match.group(1)}")
    return sorted(
        {
            candidate
            for candidate in candidates
            if re.fullmatch(r"[A-Z]{1,3}-\d{3,5}", candidate)
        },
        key=lambda value: (-len(value), value),
    )


def _consolidate_ocr_lines(
    lines: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    ordered = sorted(
        lines,
        key=lambda item: (
            -float(item.get("score") or 0),
            -len(_clean(item.get("text"))),
        ),
    )
    deduplicated: list[dict[str, Any]] = []
    seen_lines: set[tuple[str, int, int]] = set()
    for item in ordered:
        text = _clean(item.get("text"))
        if not text:
            continue
        try:
            x = float(item["x"])
            y = float(item["y"])
        except (KeyError, TypeError, ValueError):
            continue
        key = (text.casefold(), round(x / 18), round(y / 18))
        if key in seen_lines:
            continue
        seen_lines.add(key)
        deduplicated.append({**item, "text": text, "x": x, "y": y})
    merged = list(deduplicated)
    for item in _merge_ocr_lines_by_row(deduplicated):
        text = _clean(item.get("text"))
        if not text:
            continue
        key = (
            text.casefold(),
            round(float(item["x"]) / 18),
            round(float(item["y"]) / 18),
        )
        if key in seen_lines:
            continue
        seen_lines.add(key)
        merged.append(item)
    return merged


def parse_annotated_image(
    filename: str,
    content: bytes,
    *,
    force_fallback: bool = False,
) -> DeterministicParseResult:
    try:
        import cv2
        import numpy as np
        from PIL import Image
    except Exception as error:
        raise ValueError(
            f"图片标注解析依赖不可用：{type(error).__name__}: {error}"
        ) from error
    try:
        import pytesseract
        from pytesseract import Output
    except Exception:  # noqa: BLE001
        pytesseract = None
        Output = None

    image = cv2.imdecode(np.frombuffer(content, np.uint8), cv2.IMREAD_COLOR)
    if image is None:
        raise ValueError("图片无法解码")
    height, width = image.shape[:2]
    languages = "chi_sim+eng"
    extra_warnings: list[dict[str, Any]] = []
    tesseract_available = pytesseract is not None
    ocr_view_count = 0

    def read_ocr_lines(
        target,
        *,
        offset_x: float = 0,
        offset_y: float = 0,
        scale: float = 1,
        source: str = "tesseract",
    ) -> list[dict[str, Any]]:
        nonlocal tesseract_available
        if pytesseract is None or not tesseract_available:
            return []
        try:
            data = pytesseract.image_to_data(
                target,
                lang=languages,
                output_type=Output.DICT,
                config="--psm 11",
            )
        except Exception as error:  # noqa: BLE001
            try:
                data = pytesseract.image_to_data(
                    Image.open(io.BytesIO(content)).convert("RGB")
                    if scale == 1
                    else Image.fromarray(cv2.cvtColor(target, cv2.COLOR_BGR2RGB)),
                    lang="eng",
                    output_type=Output.DICT,
                    config="--psm 11",
                )
            except Exception:  # noqa: BLE001
                tesseract_available = False
                if not any(
                    item.get("code") == "tesseract_unavailable"
                    for item in extra_warnings
                ):
                    extra_warnings.append(
                        {
                            "code": "tesseract_unavailable",
                            "message": (
                                "Tesseract 不可用或缺少语言包，"
                                "图片基础 OCR 已继续使用 RapidOCR："
                                f"{type(error).__name__}"
                            ),
                        }
                    )
                return []
        lines: list[dict[str, Any]] = []
        for index, raw_text in enumerate(data.get("text") or []):
            text = _clean(raw_text)
            if not text:
                continue
            left = int(data["left"][index])
            top = int(data["top"][index])
            box_width = int(data["width"][index])
            box_height = int(data["height"][index])
            try:
                score = max(0.0, min(1.0, float(data["conf"][index]) / 100))
            except (KeyError, TypeError, ValueError, IndexError):
                score = 0.6
            lines.append(
                {
                    "text": text,
                    "x": offset_x + (left + box_width / 2) / scale,
                    "y": offset_y + (top + box_height / 2) / scale,
                    "width": box_width / scale,
                    "height": box_height / scale,
                    "score": score,
                    "source": source,
                }
            )
        return lines

    def read_hull_label_lines() -> list[dict[str, Any]]:
        """OCR dark label plaques separately so small hull numbers stay intact."""
        if pytesseract is None or not tesseract_available:
            return []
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
                    "score": 0.72,
                    "source": "tesseract_label",
                }
            )
        return labels

    gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
    clahe = cv2.createCLAHE(clipLimit=2.0, tileGridSize=(8, 8)).apply(gray)
    blurred = cv2.GaussianBlur(clahe, (3, 3), 0)
    adaptive = cv2.adaptiveThreshold(
        blurred,
        255,
        cv2.ADAPTIVE_THRESH_GAUSSIAN_C,
        cv2.THRESH_BINARY,
        31,
        11,
    )
    inverted = cv2.bitwise_not(adaptive)
    encoded, compressed_buffer = cv2.imencode(
        ".jpg",
        image,
        [int(cv2.IMWRITE_JPEG_QUALITY), 82],
    )
    compressed_image = (
        cv2.imdecode(compressed_buffer, cv2.IMREAD_COLOR)
        if encoded
        else image
    )
    ocr_variants = [
        ("original", image),
        ("jpeg_82", compressed_image),
        ("grayscale_clahe", cv2.cvtColor(clahe, cv2.COLOR_GRAY2BGR)),
        ("adaptive_threshold", cv2.cvtColor(adaptive, cv2.COLOR_GRAY2BGR)),
        ("inverted_threshold", cv2.cvtColor(inverted, cv2.COLOR_GRAY2BGR)),
    ]

    ocr_lines: list[dict[str, Any]] = []
    rapidocr_failed = False
    rapidocr_warning_added = False

    def add_rapidocr_warning(error: Exception) -> None:
        nonlocal rapidocr_warning_added
        if rapidocr_warning_added:
            return
        rapidocr_warning_added = True
        extra_warnings.append(
            {
                "code": "rapidocr_unavailable",
                "message": (
                    "RapidOCR 不可用或识别失败，已保留 Tesseract 结果继续解析："
                    f"{type(error).__name__}: {error}"
                ),
            }
        )

    def run_tesseract_views() -> None:
        nonlocal ocr_view_count
        if pytesseract is None or not tesseract_available:
            if not any(
                item.get("code") == "tesseract_unavailable"
                for item in extra_warnings
            ):
                extra_warnings.append(
                    {
                        "code": "tesseract_unavailable",
                        "message": (
                            "Tesseract Python 绑定不可用，图片增强回退仅使用 RapidOCR。"
                        ),
                    }
                )
            return
        ocr_lines.extend(read_ocr_lines(image))
        ocr_view_count += 1
        ocr_lines.extend(read_hull_label_lines())
        for _, variant in ocr_variants[2:]:
            ocr_lines.extend(
                read_ocr_lines(
                    variant,
                    source="tesseract_preprocessed",
                )
            )
            ocr_view_count += 1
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
                        source="tesseract_tile",
                    )
                )
                ocr_view_count += 1

    grid_columns = max(1, min(3, math.ceil(width / 900)))
    grid_rows = max(1, min(3, math.ceil(height / 900)))

    def run_rapidocr_tiles() -> None:
        nonlocal ocr_view_count
        # Oversized whole-image OCR can shrink small painted labels below the
        # recognizer's useful text scale. Re-read overlapping tiles and map the
        # detected coordinates back to the original image.
        for row_index in range(grid_rows):
            top = max(0, round(row_index * height / grid_rows) - 60)
            bottom = min(
                height,
                round((row_index + 1) * height / grid_rows) + 60,
            )
            for column_index in range(grid_columns):
                left = max(0, round(column_index * width / grid_columns) - 60)
                right = min(
                    width,
                    round((column_index + 1) * width / grid_columns) + 60,
                )
                crop = image[top:bottom, left:right]
                scale = min(
                    2.0,
                    max(1.0, 1800.0 / max(1, crop.shape[0], crop.shape[1])),
                )
                enlarged = cv2.resize(
                    crop,
                    None,
                    fx=scale,
                    fy=scale,
                    interpolation=cv2.INTER_CUBIC,
                )
                for item in rapidocr_lines(enlarged):
                    ocr_lines.append(
                        {
                            **item,
                            "x": left + float(item["x"]) / scale,
                            "y": top + float(item["y"]) / scale,
                            "width": max(1.0, float(item["width"]) / scale),
                            "height": max(1.0, float(item["height"]) / scale),
                            "source": "rapidocr_tile",
                        }
                    )
                ocr_view_count += 1

    # Fast primary pass: one contrast-normalized whole view plus overlapping
    # tiles. Most annotated images stop here, avoiding a full Tesseract sweep
    # and repeated RapidOCR variants.
    try:
        for _, variant in (ocr_variants[0], ocr_variants[2]):
            ocr_lines.extend(rapidocr_lines(variant))
            ocr_view_count += 1
        run_rapidocr_tiles()
    except Exception as error:  # noqa: BLE001
        rapidocr_failed = True
        add_rapidocr_warning(error)

    primary_lines = _consolidate_ocr_lines(ocr_lines)
    primary_hull_candidates = {
        candidate
        for item in primary_lines
        for candidate in _hull_candidates_from_ocr(
            _clean(item.get("text"))
        )
    }
    strong_text_count = sum(
        1
        for item in primary_lines
        if len(_clean(item.get("text"))) >= 2
        and float(item.get("score") or 0) >= 0.78
    )
    partial_hull_pattern = re.compile(
        r"\b[A-Z]{1,3}\s*[-_.]?\s*\d{1,4}\b",
        re.IGNORECASE,
    )
    partial_hull_hint = any(
        partial_hull_pattern.search(_clean(item.get("text")))
        and not _hull_candidates_from_ocr(_clean(item.get("text")))
        for item in primary_lines
    )
    # Fall back to the full OCR sweep only when the primary pass failed, found
    # no reliable hull labels, and the image does not already contain plenty
    # of clear text (for example a "no data" frame).
    fallback_used = bool(
        force_fallback
        or rapidocr_failed
        or partial_hull_hint
        or (
            len(primary_hull_candidates) < 3
            and (
                primary_hull_candidates
                or strong_text_count < 4
            )
        )
    )
    if fallback_used:
        if not rapidocr_failed:
            try:
                for _, variant in (ocr_variants[1], *ocr_variants[3:]):
                    ocr_lines.extend(rapidocr_lines(variant))
                    ocr_view_count += 1
            except Exception as error:  # noqa: BLE001
                rapidocr_failed = True
                add_rapidocr_warning(error)
        run_tesseract_views()

    ocr_lines = _consolidate_ocr_lines(ocr_lines)
    refined_lines: list[dict[str, Any]] = []
    for item in (
        list(ocr_lines)
        if pytesseract is not None and tesseract_available
        else []
    ):
        text = _clean(item.get("text"))
        # Fully valid hull labels do not need expensive per-label retries.
        if _hull_candidates_from_ocr(text):
            continue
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
                    "score": max(0.7, float(item.get("score") or 0.6)),
                    "source": "tesseract_refined",
                }
            )
    if refined_lines:
        ocr_lines = _consolidate_ocr_lines([*ocr_lines, *refined_lines])
    all_ocr_text = " ".join(item["text"] for item in ocr_lines)
    observed_at, observed_at_precision = _image_time_from_text(all_ocr_text)
    observed_at_source = "image_ocr" if observed_at else ""
    if not observed_at:
        observed_at, observed_at_precision = _image_exif_time(content)
        observed_at_source = "image_metadata" if observed_at else ""
    if not observed_at:
        observed_at, observed_at_precision = _image_time_from_text(filename)
        observed_at_source = "filename" if observed_at else ""
    if not observed_at:
        extra_warnings.append(
            {
                "code": "image_observed_at_missing",
                "message": (
                    "图片文字、元数据和文件名均未提供明确日期时间；"
                    "观测时间保持为空，未使用系统当前时间。"
                ),
            }
        )

    hsv = cv2.cvtColor(image, cv2.COLOR_BGR2HSV)
    saturated = cv2.inRange(hsv, (0, 55, 35), (179, 255, 255))
    saturated = cv2.morphologyEx(
        saturated,
        cv2.MORPH_CLOSE,
        np.ones((5, 5), np.uint8),
    )
    edge_source = cv2.Canny(blurred, 45, 140)
    sobel_x = cv2.Sobel(blurred, cv2.CV_32F, 1, 0, ksize=3)
    sobel_y = cv2.Sobel(blurred, cv2.CV_32F, 0, 1, ksize=3)
    sobel = cv2.normalize(
        cv2.magnitude(sobel_x, sobel_y),
        None,
        0,
        255,
        cv2.NORM_MINMAX,
    ).astype(np.uint8)
    sobel_edges = cv2.threshold(sobel, 70, 255, cv2.THRESH_BINARY)[1]
    all_edges = cv2.bitwise_or(edge_source, sobel_edges)
    binary_structure = cv2.threshold(
        blurred,
        0,
        255,
        cv2.THRESH_BINARY + cv2.THRESH_OTSU,
    )[1]
    horizontal = cv2.morphologyEx(
        binary_structure,
        cv2.MORPH_OPEN,
        cv2.getStructuringElement(cv2.MORPH_RECT, (25, 1)),
    )
    vertical = cv2.morphologyEx(
        binary_structure,
        cv2.MORPH_OPEN,
        cv2.getStructuringElement(cv2.MORPH_RECT, (1, 13)),
    )
    structural_edges = cv2.dilate(
        cv2.bitwise_or(horizontal, vertical),
        np.ones((3, 3), np.uint8),
        iterations=1,
    )
    closed_edges = cv2.morphologyEx(
        cv2.bitwise_or(all_edges, structural_edges),
        cv2.MORPH_CLOSE,
        np.ones((5, 5), np.uint8),
    )
    rectangles: list[list[float]] = []
    rectangle_sources: list[set[str]] = []

    def add_rectangle(
        x: int,
        y: int,
        box_w: int,
        box_h: int,
        source: str,
    ) -> None:
        if box_w < 6 or box_h < 3 or box_w * box_h < 40:
            return
        if box_w > width * 0.98 or box_h > height * 0.65:
            return
        ratio = max(box_w, box_h) / max(1, min(box_w, box_h))
        if not 1.2 <= ratio <= 35:
            return
        candidate = [float(x), float(y), float(box_w), float(box_h)]
        left, top, candidate_width, candidate_height = candidate
        right = left + candidate_width
        bottom = top + candidate_height
        for existing_index, existing in enumerate(rectangles):
            existing_left, existing_top, existing_width, existing_height = existing
            existing_right = existing_left + existing_width
            existing_bottom = existing_top + existing_height
            intersection_width = max(
                0.0,
                min(right, existing_right) - max(left, existing_left),
            )
            intersection_height = max(
                0.0,
                min(bottom, existing_bottom) - max(top, existing_top),
            )
            intersection = intersection_width * intersection_height
            union = (
                candidate_width * candidate_height
                + existing_width * existing_height
                - intersection
            )
            if union > 0 and intersection / union >= 0.55:
                rectangle_sources[existing_index].add(source)
                return
        rectangles.append(candidate)
        rectangle_sources.append({source})

    for source_name, source_mask in (
        ("color", saturated),
        ("gradient", all_edges),
        ("structure", structural_edges),
        ("closed", closed_edges),
    ):
        contours, _ = cv2.findContours(
            source_mask,
            cv2.RETR_EXTERNAL,
            cv2.CHAIN_APPROX_SIMPLE,
        )
        for contour in contours:
            add_rectangle(*cv2.boundingRect(contour), source=source_name)
            if len(rectangles) >= MAX_IMAGE_RECTANGLES:
                break
        if len(rectangles) >= MAX_IMAGE_RECTANGLES:
            break
    contours, _ = cv2.findContours(
        closed_edges,
        cv2.RETR_LIST,
        cv2.CHAIN_APPROX_SIMPLE,
    )
    for contour in contours:
        x, y, box_w, box_h = cv2.boundingRect(contour)
        fill_ratio = cv2.contourArea(contour) / max(1, box_w * box_h)
        if fill_ratio < 0.18:
            continue
        add_rectangle(x, y, box_w, box_h, source="closed_contour")
        if len(rectangles) >= MAX_IMAGE_RECTANGLES:
            break
    return extract_image_records_from_ocr(
        filename=filename,
        width=width,
        height=height,
        observed_at=observed_at,
        observed_at_precision=observed_at_precision,
        observed_at_source=observed_at_source,
        ocr_lines=ocr_lines,
        rectangles=rectangles,
        review_rectangle_indexes=[
            index
            for index, sources in enumerate(rectangle_sources)
            if len(sources) >= 3
            and sources
            & {"structure", "closed", "closed_contour"}
            and sources & {"color", "gradient"}
            and rectangles[index][2] * rectangles[index][3] >= 400
        ],
        extra_warnings=extra_warnings,
        extra_metadata={
            "ocr_view_count": ocr_view_count,
            "ocr_fallback_used": fallback_used,
            "ocr_primary_hull_count": len(primary_hull_candidates),
        },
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
        conversion_warnings: list[dict[str, Any]] = []
        conversion_diagnostics: list[dict[str, Any]] = []
        for member in archive.members:
            if member.file_type == "excel":
                sheet_entries, sheet_warnings, sheet_diagnostics = (
                    _xlsx_csv_entries_with_diagnostics(
                        member.filename,
                        member.content,
                    )
                )
                entries.extend(sheet_entries)
                conversion_warnings.extend(sheet_warnings)
                conversion_diagnostics.extend(sheet_diagnostics)
            else:
                entries.append((member.path, member.content))
        if not entries:
            raise ValueError("ZIP 内没有可识别的射击公告表格")
        result = parse_shooting_bulletin_entries(
            entries,
            source_label=filename,
            initial_warnings=conversion_warnings,
            initial_diagnostics=conversion_diagnostics,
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
        block_sources: list[dict[str, Any]] = []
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
            block_sources.extend(
                {
                    "file": member.path,
                    "start": block.start + text_offset,
                    "end": block.end + text_offset,
                    "kind": block.kind,
                }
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
                "block_sources": block_sources,
                "archive_ignored_files": archive.ignored_files,
                "archive_uncompressed_size": archive.uncompressed_size,
            },
            warnings=warnings,
            media_type="application/zip",
            page_count=page_offset,
        )

    if any(member.file_type != "image" for member in archive.members):
        raise ValueError("图片 ZIP 中只能包含图片文件")
    if len(archive.members) > 1 and REPORT_IMAGE_PARSE_WORKERS > 1:
        worker_count = min(REPORT_IMAGE_PARSE_WORKERS, len(archive.members))
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="report-image",
        ) as executor:
            results = list(
                executor.map(
                    lambda member: parse_annotated_image(
                        member.path,
                        member.content,
                    ),
                    archive.members,
                )
            )
    else:
        results = [
            parse_annotated_image(member.path, member.content)
            for member in archive.members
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
                    "deterministic": True,
                    "deterministic_source": "structured_or_annotation",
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
