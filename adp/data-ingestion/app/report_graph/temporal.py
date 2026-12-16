from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone as dt_timezone
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


DEFAULT_TIMEZONE = "Asia/Shanghai"


@dataclass(frozen=True)
class TemporalResult:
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


def _zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name or DEFAULT_TIMEZONE)
    except ZoneInfoNotFoundError:
        return ZoneInfo("UTC")


def _anchor_datetime(anchor: datetime | None, zone: ZoneInfo) -> datetime:
    value = anchor or datetime.now(UTC)
    if value.tzinfo is None:
        return value.replace(tzinfo=zone)
    return value.astimezone(zone)


def _utc(value: datetime | None) -> datetime | None:
    return value.astimezone(UTC) if value is not None else None


def _day_start(day: date, zone: ZoneInfo) -> datetime:
    return datetime.combine(day, time.min, tzinfo=zone)


def _day_end(day: date, zone: ZoneInfo) -> datetime:
    return datetime.combine(day, time(23, 59, 59, 999000), tzinfo=zone)


def _period_bounds(
    day: date, period: str, zone: ZoneInfo
) -> tuple[datetime, datetime, str]:
    if period in {"凌晨", "夜间"}:
        return (
            datetime.combine(day, time(0, 0), tzinfo=zone),
            datetime.combine(day, time(6, 0), tzinfo=zone),
            "day_part",
        )
    if period == "上午":
        return (
            datetime.combine(day, time(6, 0), tzinfo=zone),
            datetime.combine(day, time(12, 0), tzinfo=zone),
            "day_part",
        )
    if period == "中午":
        return (
            datetime.combine(day, time(11, 0), tzinfo=zone),
            datetime.combine(day, time(14, 0), tzinfo=zone),
            "day_part",
        )
    if period == "下午":
        return (
            datetime.combine(day, time(12, 0), tzinfo=zone),
            datetime.combine(day, time(18, 0), tzinfo=zone),
            "day_part",
        )
    if period in {"晚上", "傍晚"}:
        return (
            datetime.combine(day, time(18, 0), tzinfo=zone),
            datetime.combine(day, time(23, 59, 59, 999000), tzinfo=zone),
            "day_part",
        )
    return _day_start(day, zone), _day_end(day, zone), "day"


def _result(
    *,
    raw_text: str,
    start: datetime | None,
    end: datetime | None,
    granularity: str,
    anchor: datetime,
    expression_type: str,
    timezone: str,
    inferred_by: str,
    valid_from: datetime | None = None,
    valid_to: datetime | None = None,
    observed_at: datetime | None = None,
) -> TemporalResult:
    processed_at = datetime.now(UTC)
    reported_at = _utc(anchor)
    occurred_at = _utc(start or end)
    resolved_valid_from = _utc(valid_from or start)
    resolved_valid_to = _utc(valid_to or end)
    explicit_closed_range = (
        expression_type == "absolute_range"
        and resolved_valid_to is not None
    )
    explicit_point = (
        granularity in {"minute", "second"}
        and resolved_valid_to is not None
    )
    if granularity == "unknown":
        validity_state = "unknown"
        time_precision = "unknown"
    elif granularity in {"minute", "second"}:
        validity_state = "closed" if explicit_point else "unknown"
        time_precision = "exact"
    elif explicit_closed_range:
        validity_state = "closed"
        time_precision = "range"
    elif granularity == "range":
        validity_state = "unknown"
        time_precision = "range"
    elif granularity in {"day", "day_part"}:
        validity_state = "unknown"
        time_precision = "approximate"
    elif granularity == "fuzzy_range":
        validity_state = "unknown"
        time_precision = "approximate"
    else:
        validity_state = "unknown"
        time_precision = "approximate"
    return TemporalResult(
        raw_text=raw_text,
        normalized_start=_utc(start),
        normalized_end=_utc(end),
        lower_bound=_utc(start),
        upper_bound=_utc(end),
        occurred_at=occurred_at,
        observed_at=_utc(observed_at) if observed_at else reported_at,
        reported_at=reported_at,
        processed_at=processed_at,
        valid_from=resolved_valid_from,
        valid_to=resolved_valid_to,
        validity_state=validity_state,
        time_precision=time_precision,
        granularity=granularity,
        anchor="report.issued_at",
        expression_type=expression_type,
        timezone=timezone,
        inferred_by=inferred_by,
    )


def _absolute_date_pattern(text: str) -> re.Match[str] | None:
    return re.search(
        r"(?P<year>20\d{2})\s*[年./-]\s*"
        r"(?P<month>1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?P<day>3[01]|[12]\d|0?[1-9])\s*日?",
        text,
    )


def _month_day_pattern(
    text: str,
) -> re.Match[str] | None:
    return re.search(
        r"(?<!\d)(?P<month>1[0-2]|0?[1-9])"
        r"(?:\s*月\s*|[-/.])\s*"
        r"(?P<day>3[01]|[12]\d|0?[1-9])\s*日?",
        text,
    )


def _nearest_year(
    anchor: datetime,
    month: int,
    day: int,
) -> date | None:
    candidates = [
        candidate
        for year in (anchor.year - 1, anchor.year, anchor.year + 1)
        if (candidate := _safe_date(year, month, day)) is not None
    ]
    if not candidates:
        return None
    return min(
        candidates,
        key=lambda candidate: abs((candidate - anchor.date()).days),
    )


def _safe_date(year: int, month: int, day: int) -> date | None:
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _absolute_datetime_component(
    value: str,
    zone: ZoneInfo,
) -> tuple[datetime, bool] | None:
    match = re.fullmatch(
        r"\s*(?P<year>20\d{2})\s*[年./-]\s*"
        r"(?P<month>1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?P<day>3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*T?\s*(?P<hour>[01]?\d|2[0-3]):"
        r"(?P<minute>[0-5]\d)"
        r"(?::(?P<second>[0-5]\d))?"
        r"(?:\.(?P<fraction>\d{1,6}))?)?"
        r"\s*(?P<tz>Z|[+-]\d{2}:?\d{2})?\s*",
        value,
    )
    if match is None:
        return None
    tz_value = match.group("tz") or ""
    if not tz_value:
        component_zone: ZoneInfo | dt_timezone = zone
    elif tz_value.upper() == "Z":
        component_zone = UTC
    else:
        sign = 1 if tz_value[0] == "+" else -1
        compact = tz_value[1:].replace(":", "")
        offset_hours = int(compact[:2])
        offset_minutes = int(compact[2:])
        if offset_hours > 23 or offset_minutes > 59:
            return None
        component_zone = dt_timezone(
            sign * timedelta(hours=offset_hours, minutes=offset_minutes)
        )
    try:
        parsed = datetime(
            int(match.group("year")),
            int(match.group("month")),
            int(match.group("day")),
            int(match.group("hour") or 0),
            int(match.group("minute") or 0),
            int(match.group("second") or 0),
            int((match.group("fraction") or "").ljust(6, "0")[:6] or 0),
            tzinfo=component_zone,
        )
    except ValueError:
        return None
    return parsed, match.group("hour") is not None


def _full_datetime_range(text: str) -> tuple[str, str] | None:
    component = (
        r"20\d{2}\s*[年./-]\s*(?:1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*T?\s*(?:[01]?\d|2[0-3]):[0-5]\d"
        r"(?::[0-5]\d)?(?:\.\d{1,6})?)?"
        r"(?:\s*(?:Z|[+-]\d{2}:?\d{2}))?"
    )
    match = re.search(
        rf"(?P<start>{component})\s*(?:至|到|~|～|—)\s*"
        rf"(?P<end>{component})",
        text,
    )
    if match is None:
        return None
    return match.group("start"), match.group("end")


def parse_temporal_expression(
    raw_text: str,
    anchor: datetime | None,
    *,
    timezone: str = DEFAULT_TIMEZONE,
    observed_at: datetime | None = None,
) -> TemporalResult:
    zone = _zone(timezone)
    anchor_local = _anchor_datetime(anchor, zone)
    text = (raw_text or "").strip()
    if not text:
        return _result(
            raw_text="",
            start=None,
            end=None,
            granularity="unknown",
            anchor=anchor_local,
            expression_type="unknown",
            timezone=timezone,
            inferred_by="none",
            observed_at=observed_at,
        )

    full_range = _full_datetime_range(text)
    if full_range is not None:
        start_component = _absolute_datetime_component(full_range[0], zone)
        end_component = _absolute_datetime_component(full_range[1], zone)
        if start_component is not None and end_component is not None:
            start, start_has_time = start_component
            end, end_has_time = end_component
            if end >= start:
                return _result(
                    raw_text=text,
                    start=start,
                    end=end,
                    granularity="range" if start_has_time or end_has_time else "day",
                    anchor=anchor_local,
                    expression_type="absolute_range",
                    timezone=timezone,
                    inferred_by="explicit_datetime_range",
                    observed_at=observed_at,
                )

    absolute = _absolute_date_pattern(text)
    if absolute:
        first_day = _safe_date(
            int(absolute.group("year")),
            int(absolute.group("month")),
            int(absolute.group("day")),
        )
        if first_day is not None:
            tail = text[absolute.end() :]
            range_match = re.search(
                r"\s*(?P<start_period>凌晨|上午|中午|下午|傍晚|晚上|夜间)?"
                r"\s*(?:至|到|—|-)\s*(?:"
                r"(?P<full_year>20\d{2})\s*[年./-]\s*"
                r"(?P<full_month>1[0-2]|0?[1-9])\s*[月./-]\s*"
                r"(?P<full_day>3[01]|[12]\d|0?[1-9])\s*日?"
                r"|(?:(?P<month>1[0-2]|0?[1-9])\s*月\s*)?"
                r"(?P<day>3[01]|[12]\d|0?[1-9])\s*日?"
                r")\s*(?P<end_period>凌晨|上午|中午|下午|傍晚|晚上|夜间)?",
                tail,
            )
            if range_match:
                end_day = _safe_date(
                    int(range_match.group("full_year") or first_day.year),
                    int(
                        range_match.group("full_month")
                        or range_match.group("month")
                        or first_day.month
                    ),
                    int(range_match.group("full_day") or range_match.group("day")),
                )
                if end_day is not None:
                    if end_day < first_day:
                        return _result(
                            raw_text=text,
                            start=None,
                            end=None,
                            granularity="unknown",
                            anchor=anchor_local,
                            expression_type="unresolved",
                            timezone=timezone,
                            inferred_by="reversed_date_range",
                            observed_at=observed_at,
                        )
                    start, _unused_end, _unused_granularity = _period_bounds(
                        first_day,
                        range_match.group("start_period") or "",
                        zone,
                    )
                    _unused_start, end, _unused_granularity = _period_bounds(
                        end_day,
                        range_match.group("end_period") or "",
                        zone,
                    )
                    return _result(
                        raw_text=text,
                        start=start,
                        end=end,
                        granularity="range",
                        anchor=anchor_local,
                        expression_type="absolute_range",
                        timezone=timezone,
                        inferred_by="explicit_date_range",
                        observed_at=observed_at,
                    )
            period = next(
                (
                    item
                    for item in ("凌晨", "上午", "中午", "下午", "傍晚", "晚上", "夜间")
                    if item in text
                ),
                "",
            )
            start, end, granularity = _period_bounds(first_day, period, zone)
            clock = re.search(r"(?P<hour>[01]?\d|2[0-3]):(?P<minute>[0-5]\d)", text)
            if clock:
                point = datetime.combine(
                    first_day,
                    time(int(clock.group("hour")), int(clock.group("minute"))),
                    tzinfo=zone,
                )
                start = point
                end = point + timedelta(minutes=1)
                granularity = "minute"
            return _result(
                raw_text=text,
                start=start,
                end=end,
                granularity=granularity,
                anchor=anchor_local,
                expression_type="absolute",
                timezone=timezone,
                inferred_by="explicit_date",
                observed_at=observed_at,
            )

    month_day = _month_day_pattern(text)
    if month_day:
        first_day = _nearest_year(
            anchor_local,
            int(month_day.group("month")),
            int(month_day.group("day")),
        )
        if first_day is not None:
            tail = text[month_day.end() :]
            range_match = re.search(
                r"(?:至|到|—|-)\s*"
                r"(?:(?P<month>1[0-2]|0?[1-9])\s*月\s*)?"
                r"(?P<day>3[01]|[12]\d|0?[1-9])\s*日?"
                r"\s*(?P<end_period>凌晨|上午|中午|下午|傍晚|晚上|夜间)?",
                tail,
            )
            if range_match:
                end_day = _safe_date(
                    first_day.year,
                    int(range_match.group("month") or first_day.month),
                    int(range_match.group("day")),
                )
                if end_day is not None and end_day < first_day:
                    end_day = _safe_date(
                        first_day.year + 1,
                        end_day.month,
                        end_day.day,
                    )
                if end_day is not None:
                    start_period = next(
                        (
                            item
                            for item in (
                                "凌晨",
                                "上午",
                                "中午",
                                "下午",
                                "傍晚",
                                "晚上",
                                "夜间",
                            )
                            if item in text[month_day.end() :]
                            and text.find(
                                item,
                                month_day.end(),
                            )
                            < month_day.end() + range_match.start()
                        ),
                        "",
                    )
                    end_period = range_match.group("end_period") or ""
                    start, _unused_end, _unused_granularity = _period_bounds(
                        first_day,
                        start_period,
                        zone,
                    )
                    _unused_start, end, _unused_granularity = _period_bounds(
                        end_day,
                        end_period,
                        zone,
                    )
                    return _result(
                        raw_text=text,
                        start=start,
                        end=end,
                        granularity="range",
                        anchor=anchor_local,
                        expression_type="absolute_range",
                        timezone=timezone,
                        inferred_by="anchor_year_month_day_range",
                        observed_at=observed_at,
                    )
            period = next(
                (
                    item
                    for item in (
                        "凌晨",
                        "上午",
                        "中午",
                        "下午",
                        "傍晚",
                        "晚上",
                        "夜间",
                    )
                    if item in text
                ),
                "",
            )
            start, end, granularity = _period_bounds(
                first_day,
                period,
                zone,
            )
            clock = re.search(
                r"(?P<hour>[01]?\d|2[0-3]):(?P<minute>[0-5]\d)",
                text,
            )
            if clock:
                point = datetime.combine(
                    first_day,
                    time(int(clock.group("hour")), int(clock.group("minute"))),
                    tzinfo=zone,
                )
                start = point
                end = point + timedelta(minutes=1)
                granularity = "minute"
            return _result(
                raw_text=text,
                start=start,
                end=end,
                granularity=granularity,
                anchor=anchor_local,
                expression_type="absolute",
                timezone=timezone,
                inferred_by="anchor_year_month_day",
                observed_at=observed_at,
            )

    duration = re.search(
        r"(?:持续|连续|历时|约)\s*(?:[^。；\n]{0,12}?)"
        r"(?P<count>[一二三四五六七八九十\d]+)\s*"
        r"(?P<unit>小时|钟头|分钟|天|日|周|月)",
        text,
    )
    if duration:
        count = _parse_count(duration.group("count"))
        unit = duration.group("unit")
        delta = {
            "小时": timedelta(hours=count),
            "钟头": timedelta(hours=count),
            "分钟": timedelta(minutes=count),
            "天": timedelta(days=count),
            "日": timedelta(days=count),
            "周": timedelta(days=count * 7),
            "月": timedelta(days=count * 30),
        }[unit]
        start = anchor_local - delta
        end = anchor_local
        return _result(
            raw_text=text,
            start=start,
            end=end,
            granularity="fuzzy_range",
            anchor=anchor_local,
            expression_type="duration",
            timezone=timezone,
            inferred_by="relative_duration",
            observed_at=observed_at,
        )

    relative_day: date | None = None
    relative_expression = ""
    for token, offset in (
        ("大前天", -3),
        ("前天", -2),
        ("昨天", -1),
        ("昨日", -1),
        ("今天", 0),
        ("今日", 0),
        ("当天", 0),
        ("明天", 1),
        ("明日", 1),
    ):
        if token in text:
            relative_day = anchor_local.date() + timedelta(days=offset)
            relative_expression = token
            break
    if relative_day is not None:
        period = next(
            (
                item
                for item in ("凌晨", "上午", "中午", "下午", "傍晚", "晚上", "夜间")
                if item in text
            ),
            "",
        )
        start, end, granularity = _period_bounds(relative_day, period, zone)
        return _result(
            raw_text=text,
            start=start,
            end=end,
            granularity=granularity,
            anchor=anchor_local,
            expression_type="relative",
            timezone=timezone,
            inferred_by=f"anchor:{relative_expression}",
            observed_at=observed_at,
        )

    if "近日" in text or "最近" in text:
        start = anchor_local - timedelta(days=7)
        return _result(
            raw_text=text,
            start=start,
            end=anchor_local,
            granularity="fuzzy_range",
            anchor=anchor_local,
            expression_type="fuzzy",
            timezone=timezone,
            inferred_by="relative_recent_window",
            observed_at=observed_at,
        )
    if "此前" in text or "之前" in text:
        start = anchor_local - timedelta(days=30)
        return _result(
            raw_text=text,
            start=start,
            end=anchor_local,
            granularity="fuzzy_range",
            anchor=anchor_local,
            expression_type="fuzzy",
            timezone=timezone,
            inferred_by="relative_prior_window",
            observed_at=observed_at,
        )

    military_date = re.search(
        r"(?<!\d)(?P<month>0[1-9]|1[0-2])(?P<day>0[1-9]|[12]\d|3[01])(?!\d)", text
    )
    if military_date:
        month = int(military_date.group("month"))
        day_value = int(military_date.group("day"))
        candidates = [
            candidate
            for year in (
                anchor_local.year - 1,
                anchor_local.year,
                anchor_local.year + 1,
            )
            if (candidate := _safe_date(year, month, day_value)) is not None
        ]
        if candidates:
            day = min(
                candidates,
                key=lambda candidate: abs((candidate - anchor_local.date()).days),
            )
            start, end, granularity = _period_bounds(day, "", zone)
            return _result(
                raw_text=text,
                start=start,
                end=end,
                granularity=granularity,
                anchor=anchor_local,
                expression_type="military_shorthand",
                timezone=timezone,
                inferred_by="month_day_shorthand",
                observed_at=observed_at,
            )

    period = next(
        (
            item
            for item in ("凌晨", "上午", "中午", "下午", "傍晚", "晚上", "夜间")
            if item in text
        ),
        "",
    )
    if period:
        start, end, granularity = _period_bounds(anchor_local.date(), period, zone)
        return _result(
            raw_text=text,
            start=start,
            end=end,
            granularity=granularity,
            anchor=anchor_local,
            expression_type="relative",
            timezone=timezone,
            inferred_by="anchor_day_part",
            observed_at=observed_at,
        )

    return _result(
        raw_text=text,
        start=None,
        end=None,
        granularity="unknown",
        anchor=anchor_local,
        expression_type="unresolved",
        timezone=timezone,
        inferred_by="unresolved",
        observed_at=observed_at,
    )


def _parse_count(value: str) -> int:
    if value.isdigit():
        return max(1, int(value))
    numerals = {
        "一": 1,
        "二": 2,
        "三": 3,
        "四": 4,
        "五": 5,
        "六": 6,
        "七": 7,
        "八": 8,
        "九": 9,
        "十": 10,
    }
    if value in numerals:
        return numerals[value]
    if value.startswith("十") and len(value) == 2:
        return 10 + numerals.get(value[1], 0)
    if "十" in value:
        tens, _, units = value.partition("十")
        return numerals.get(tens, 1) * 10 + numerals.get(units, 0)
    return 1


def find_temporal_expression(
    text: str,
    anchor: datetime | None,
    *,
    timezone: str = DEFAULT_TIMEZONE,
) -> TemporalResult | None:
    patterns = (
        r"20\d{2}\s*[年./-]\s*(?:1[0-2]|0?[1-9])\s*[月./-]\s*"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?"
        r"(?:\s*(?:至|到|—|-)\s*(?:(?:1[0-2]|0?[1-9])\s*月\s*)?"
        r"(?:3[01]|[12]\d|0?[1-9])\s*日?)?",
        r"(?:大前天|前天|昨天|昨日|今天|今日|当天|明天|明日)"
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)?",
        r"(?:近日|最近|此前|之前)(?:[^。；\n]{0,30})?",
        r"(?:持续|连续|历时|约)\s*(?:[^。；\n]{0,12}?)"
        r"[一二三四五六七八九十\d]+\s*(?:小时|钟头|分钟|天|日|周|月)",
        r"(?<!\d)(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])(?!\d)",
        r"(?:凌晨|上午|中午|下午|傍晚|晚上|夜间)",
    )
    for pattern in patterns:
        match = re.search(pattern, text)
        if match:
            return parse_temporal_expression(
                match.group(0),
                anchor,
                timezone=timezone,
            )
    return None
