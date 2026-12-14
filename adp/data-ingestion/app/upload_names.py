from __future__ import annotations

import re
from email.header import decode_header
from pathlib import Path


def safe_upload_filename(value: str, fallback: str = "unnamed") -> str:
    """Decode RFC 2047 multipart filenames and return a safe basename."""

    decoded: list[str] = []
    try:
        for part, charset in decode_header(str(value or "")):
            if isinstance(part, bytes):
                decoded.append(
                    part.decode(charset or "utf-8", errors="replace")
                )
            else:
                decoded.append(part)
    except Exception:  # noqa: BLE001
        decoded = [str(value or "")]
    basename = Path("".join(decoded).replace("\\", "/")).name.strip()
    basename = re.sub(r"[\x00-\x1f\x7f]", "_", basename)
    if not basename or basename in {".", ".."}:
        return fallback
    return basename[:255]
