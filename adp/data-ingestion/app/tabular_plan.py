# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Iterable, Literal


HeaderMode = Literal["auto", "manual", "none"]
HEADER_SCAN_LIMIT = 20
HEADER_KEYWORDS = {
    "id",
    "编号",
    "编码",
    "名称",
    "姓名",
    "日期",
    "时间",
    "类型",
    "状态",
    "数量",
    "地址",
    "行政区",
    "说明",
    "备注",
    "name",
    "date",
    "time",
    "type",
    "status",
    "count",
    "amount",
    "region",
    "description",
}


@dataclass(frozen=True)
class SheetParsePlan:
    sheet_name: str = ""
    header_mode: HeaderMode = "auto"
    header_row: int | None = None
    data_start_row: int | None = None

    @classmethod
    def from_value(cls, value: dict[str, Any] | None, *, sheet_name: str = "") -> SheetParsePlan:
        raw = value if isinstance(value, dict) else {}
        mode = str(raw.get("header_mode") or "auto").strip().lower()
        if mode not in {"auto", "manual", "none"}:
            raise ValueError(f"工作表「{sheet_name or '未命名'}」的表头模式无效：{mode}")
        header_row = _positive_row(raw.get("header_row"))
        data_start_row = _positive_row(raw.get("data_start_row"))
        if mode == "manual" and header_row is None:
            raise ValueError(f"工作表「{sheet_name or '未命名'}」需要指定表头行")
        return cls(
            sheet_name=sheet_name or str(raw.get("sheet_name") or "").strip(),
            header_mode=mode,
            header_row=header_row,
            data_start_row=data_start_row,
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "sheet_name": self.sheet_name,
            "header_mode": self.header_mode,
            "header_row": self.header_row,
            "data_start_row": self.data_start_row,
        }


def normalize_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return value.strip() if isinstance(value, str) else value
    return str(value)


def unique_columns(values: Iterable[Any]) -> list[str]:
    counts: dict[str, int] = {}
    columns: list[str] = []
    for index, value in enumerate(values):
        base = (
            str(value).strip()
            if value is not None and str(value).strip()
            else f"column_{index + 1}"
        )
        counts[base] = counts.get(base, 0) + 1
        columns.append(base if counts[base] == 1 else f"{base}_{counts[base]}")
    return columns


def normalize_row(row: dict[Any, Any]) -> dict[str, Any]:
    return {
        str(key).strip() if str(key).strip() else f"column_{index + 1}": normalize_value(
            value
        )
        for index, (key, value) in enumerate(row.items())
    }


def _positive_row(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        row = int(value)
    except (TypeError, ValueError) as error:
        raise ValueError("表头行号必须是正整数") from error
    if row < 1:
        raise ValueError("表头行号必须是正整数")
    return row


def _cell_text(value: Any) -> str:
    return " ".join(str(value).replace("\xa0", " ").split()) if value is not None else ""


def _nonempty_values(values: Iterable[Any]) -> list[str]:
    return [text for value in values if (text := _cell_text(value))]


def _is_numeric(value: str) -> bool:
    return bool(re.fullmatch(r"[-+]?\d+(?:\.\d+)?%?", value.replace(",", "")))


def _keyword_score(values: list[str]) -> float:
    if not values:
        return 0.0
    matches = 0
    for value in values:
        normalized = value.casefold()
        if any(keyword.casefold() in normalized for keyword in HEADER_KEYWORDS):
            matches += 1
    return min(1.0, matches / max(1, len(values)))


def header_candidates(
    rows: list[tuple[int, list[Any]]],
    *,
    merged_ranges: Iterable[dict[str, int]] | None = None,
) -> list[dict[str, Any]]:
    nonempty_rows = [
        (row_number, values)
        for row_number, values in rows
        if _nonempty_values(values)
    ][:HEADER_SCAN_LIMIT]
    width = max((len(values) for _, values in nonempty_rows), default=0)
    normalized_merges = [
        {
            "min_row": int(item.get("min_row") or 0),
            "max_row": int(item.get("max_row") or 0),
            "min_col": int(item.get("min_col") or 0),
            "max_col": int(item.get("max_col") or 0),
        }
        for item in (merged_ranges or [])
        if isinstance(item, dict)
    ]
    candidates: list[dict[str, Any]] = []
    for index, (row_number, values) in enumerate(nonempty_rows):
        cells = _nonempty_values(values)
        if not cells:
            continue
        distinct = len(set(cells))
        following = nonempty_rows[index + 1 : index + 4]
        following_ratios = [
            len(_nonempty_values(next_values)) / max(1, width)
            for _, next_values in following
        ]
        continuity = sum(following_ratios) / len(following_ratios) if following_ratios else 0
        nonempty_ratio = len(cells) / max(1, width)
        uniqueness = distinct / max(1, len(cells))
        text_ratio = sum(not _is_numeric(cell) for cell in cells) / len(cells)
        keyword_ratio = _keyword_score(cells)
        row_merges = [
            item
            for item in normalized_merges
            if item["min_row"] <= row_number <= item["max_row"]
        ]
        merged_column_span = max(
            (
                item["max_col"] - item["min_col"] + 1
                for item in row_merges
                if item["max_col"] >= item["min_col"]
            ),
            default=0,
        )
        merges_into_following_row = bool(
            any(item["max_row"] > row_number for item in row_merges)
        )
        merged_score = (
            min(1.0, len(row_merges) / max(1, len(cells))) * 0.8
            + min(1.0, merged_column_span / max(1, width)) * 0.7
            + (0.4 if merges_into_following_row else 0.0)
        )
        single_cell_penalty = 0.45 if len(cells) == 1 else 0.0
        duplicate_penalty = 0.25 if uniqueness < 0.8 else 0.0
        score = (
            nonempty_ratio * 3.0
            + continuity * 2.0
            + uniqueness * 1.5
            + text_ratio
            + keyword_ratio * 1.5
            + merged_score
            - single_cell_penalty
            - duplicate_penalty
        )
        candidates.append(
            {
                "row_number": row_number,
                "values": cells,
                "column_count": len(values),
                "nonempty_ratio": round(nonempty_ratio, 4),
                "uniqueness": round(uniqueness, 4),
                "continuity": round(continuity, 4),
                "keyword_score": round(keyword_ratio, 4),
                "merged_score": round(merged_score, 4),
                "merged_cell_count": len(row_merges),
                "score": round(score, 4),
            }
        )
    return sorted(candidates, key=lambda item: (-item["score"], item["row_number"]))


def _choose_auto(candidates: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, bool]:
    if not candidates:
        return None, False
    best = candidates[0]
    second = candidates[1] if len(candidates) > 1 else None
    reliable = (
        best["column_count"] >= 2
        and best["nonempty_ratio"] >= 0.5
        and best["continuity"] >= 0.25
        and best["uniqueness"] >= 0.8
        and best["score"] >= 4.0
    )
    ambiguous = bool(
        second
        and abs(float(best["score"]) - float(second["score"])) < 0.35
        and best["column_count"] == second["column_count"]
    )
    return best, reliable and not ambiguous


def _metadata_before_header(
    rows: list[tuple[int, list[Any]]],
    header_row: int | None,
) -> tuple[str, list[str]]:
    if header_row is None:
        return "", []
    before = [
        (row_number, _nonempty_values(values))
        for row_number, values in rows
        if row_number < header_row and _nonempty_values(values)
    ]
    if not before:
        return "", []
    title = ""
    preamble: list[str] = []
    first_values = before[0][1]
    if len(first_values) == 1 and len(first_values[0]) <= 120:
        title = first_values[0]
        preamble = [" | ".join(values) for _, values in before[1:]]
    else:
        preamble = [" | ".join(values) for _, values in before]
    return title, preamble


def parse_tabular_rows(
    rows: list[tuple[int, list[Any]]],
    plan: SheetParsePlan | dict[str, Any] | None = None,
    *,
    sheet_name: str = "",
    merged_ranges: Iterable[dict[str, int]] | None = None,
) -> dict[str, Any]:
    resolved_plan = (
        plan
        if isinstance(plan, SheetParsePlan)
        else SheetParsePlan.from_value(plan, sheet_name=sheet_name)
    )
    if resolved_plan.sheet_name and sheet_name and resolved_plan.sheet_name != sheet_name:
        raise ValueError("解析计划中的工作表名称与当前工作表不一致")
    nonempty_rows = [
        (row_number, values)
        for row_number, values in rows
        if _nonempty_values(values)
    ]
    candidates = header_candidates(
        nonempty_rows,
        merged_ranges=merged_ranges,
    )
    recommended, reliable = _choose_auto(candidates)
    mode = resolved_plan.header_mode
    header_row: int | None = None
    if mode == "manual":
        header_row = resolved_plan.header_row
        if header_row is None or header_row not in {number for number, _ in rows}:
            raise ValueError(f"工作表「{sheet_name or resolved_plan.sheet_name}」不存在表头行 {header_row}")
    elif mode == "auto" and recommended is not None:
        header_row = int(recommended["row_number"])

    if mode == "none":
        data_rows = nonempty_rows
        width = max(
            (
                len(values)
                for _, values in nonempty_rows
            ),
            default=0,
        )
        columns = [f"column_{index + 1}" for index in range(width)]
    else:
        header_values = next(
            (values for number, values in nonempty_rows if number == header_row),
            [],
        )
        columns = unique_columns(header_values)
        if not columns:
            width = max((len(values) for _, values in nonempty_rows), default=0)
            columns = [f"column_{index + 1}" for index in range(width)]
        data_rows = [
            (number, values)
            for number, values in nonempty_rows
            if header_row is None or number > header_row
        ]

    parsed_rows: list[dict[str, Any]] = []
    row_numbers: list[int] = []
    for row_number, values in data_rows:
        if len(values) > len(columns):
            for index in range(len(columns), len(values)):
                base = f"column_{index + 1}"
                candidate = base
                suffix = 2
                while candidate in columns:
                    candidate = f"{base}_{suffix}"
                    suffix += 1
                columns.append(candidate)
        padded = [*values, *([""] * max(0, len(columns) - len(values)))]
        parsed = normalize_row(
            {
                column: padded[index]
                for index, column in enumerate(columns)
            }
        )
        if any(value not in (None, "") for value in parsed.values()):
            parsed_rows.append(parsed)
            row_numbers.append(row_number)

    title, preamble = _metadata_before_header(nonempty_rows, header_row)
    data_start_row = data_rows[0][0] if data_rows else (
        (header_row + 1) if header_row is not None else None
    )
    if resolved_plan.data_start_row is not None and data_rows:
        if resolved_plan.data_start_row != data_rows[0][0]:
            raise ValueError(
                f"工作表「{sheet_name or resolved_plan.sheet_name}」的 data_start_row "
                f"与解析结果不一致"
            )
    resolved = SheetParsePlan(
        sheet_name=sheet_name or resolved_plan.sheet_name,
        header_mode=(
            "none"
            if mode == "none"
            else "manual"
            if resolved_plan.header_mode == "manual"
            else ("auto" if header_row is not None else "none")
        ),
        header_row=header_row,
        data_start_row=data_start_row,
    )
    warnings: list[str] = []
    if mode == "none":
        warnings.append("已按无表头模式解析，第一行数据会作为业务记录；列名由系统生成，可在字段映射中修正。")
    requires_confirmation = head_mode_requires_confirmation(
        mode,
        recommended,
        reliable,
        column_count=len(columns),
    )
    if requires_confirmation:
        warnings.append("未能可靠识别表头，请确认推荐表头行或手动指定。")
    return {
        "columns": columns,
        "rows": parsed_rows,
        "row_numbers": row_numbers,
        "header_mode": resolved.header_mode,
        "header_row": resolved.header_row,
        "data_start_row": resolved.data_start_row,
        "sheet_title": title,
        "preamble_text": preamble,
        "header_candidates": candidates[:8],
        "recommended_header_row": recommended["row_number"] if recommended else None,
        "header_confidence": round(float(recommended["score"]) / 10.0, 4) if recommended else 0.0,
        "merged_cells": list(merged_ranges or []),
        "requires_header_confirmation": requires_confirmation,
        "parse_plan": resolved.as_dict(),
        "warnings": warnings,
    }


def head_mode_requires_confirmation(
    mode: HeaderMode,
    recommended: dict[str, Any] | None,
    reliable: bool,
    *,
    column_count: int,
) -> bool:
    # A single-column file has no header ambiguity worth blocking on. Keep it
    # in the normal ingestion path so downstream primary-key validation still
    # reports the actionable error to the user.
    return mode == "auto" and not reliable and column_count > 1
