from __future__ import annotations

from typing import Any


INFORMATIONAL_WARNING_CODES = frozenset(
    {
        "facts_require_review",
        "non_canonical_entities_filtered",
        "user_structured_rules_replaced_builtin",
        "pdf_table_redundant",
    }
)

REMOVED_WARNING_CODES = frozenset(
    {
        # Retired global quality-gate notice. Keep historical runs readable by
        # hiding it at the API boundary instead of rewriting stored audit data.
        "quality_gate_nonblocking",
    }
)


def visible_report_warnings(
    warnings: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    return [
        dict(item)
        for item in (warnings or [])
        if isinstance(item, dict)
        and str(item.get("code") or "").strip() not in REMOVED_WARNING_CODES
    ]


def report_status_for_warnings(warnings: list[dict[str, Any]]) -> str:
    warning_codes = {
        str(item.get("code") or "")
        for item in visible_report_warnings(warnings)
    }
    return (
        "warning"
        if warning_codes.difference(INFORMATIONAL_WARNING_CODES)
        else "success"
    )


def serialize_warning_details(
    warnings: list[dict[str, Any]] | None,
) -> list[dict[str, str]]:
    details: list[dict[str, str]] = []
    for warning in visible_report_warnings(warnings):
        code = str(warning.get("code") or "").strip()
        message = str(warning.get("message") or "").strip()
        if not code and not message:
            continue
        details.append(
            {
                "code": code,
                "message": message,
                "severity": (
                    "info" if code in INFORMATIONAL_WARNING_CODES else "warning"
                ),
            }
        )
    return details
