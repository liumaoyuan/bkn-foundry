from __future__ import annotations

import math
import re
import statistics
from typing import Any


def line_confidence(lines: list[dict[str, Any]]) -> float | None:
    scores: list[float] = []
    for line in lines:
        try:
            score = float(line.get("score"))
        except (TypeError, ValueError):
            continue
        if math.isfinite(score):
            scores.append(max(0.0, min(1.0, score)))
    return round(sum(scores) / len(scores), 4) if scores else None


def _meaningful_character_count(lines: list[dict[str, Any]]) -> int:
    total = 0
    for line in lines:
        text = str(line.get("text") or "")
        total += sum(
            1
            for char in text
            if char.isalnum() or "\u4e00" <= char <= "\u9fff"
        )
    return total


def ocr_result_score(lines: list[dict[str, Any]]) -> float:
    if not lines:
        return 0.0
    confidence = line_confidence(lines) or 0.0
    characters = _meaningful_character_count(lines)
    return characters * (0.4 + 0.6 * confidence)


def choose_better_ocr_lines(
    original: list[dict[str, Any]],
    enhanced: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    original_score = ocr_result_score(original)
    enhanced_score = ocr_result_score(enhanced)
    if enhanced_score >= original_score * 1.02:
        return enhanced, "enhanced"
    return original, "original"


def _estimate_skew_angle(gray) -> float:
    import cv2
    import numpy as np

    height, width = gray.shape[:2]
    if min(height, width) < 80:
        return 0.0
    scale = min(1.0, 1400.0 / max(height, width))
    if scale < 1.0:
        gray = cv2.resize(
            gray,
            (max(1, int(width * scale)), max(1, int(height * scale))),
            interpolation=cv2.INTER_AREA,
        )
    height, width = gray.shape[:2]
    edges = cv2.Canny(gray, 40, 130)
    lines = cv2.HoughLinesP(
        edges,
        1,
        math.pi / 720,
        threshold=max(40, width // 16),
        minLineLength=max(30, width // 10),
        maxLineGap=max(8, width // 100),
    )
    if lines is None:
        return 0.0
    angles: list[float] = []
    for raw_line in lines[:200]:
        coordinates = np.asarray(raw_line, dtype=float).reshape(-1)
        if coordinates.size < 4:
            continue
        x1, y1, x2, y2 = [float(value) for value in coordinates[:4]]
        delta_x = x2 - x1
        if abs(delta_x) < 1:
            continue
        angle = math.degrees(math.atan2(y2 - y1, delta_x))
        if -12.0 <= angle <= 12.0:
            angles.append(angle)
    return round(float(statistics.median(angles)), 3) if angles else 0.0


def analyze_image_quality(image) -> dict[str, Any]:
    import cv2
    import numpy as np

    rgb = image.convert("RGB")
    array = np.asarray(rgb)
    gray = cv2.cvtColor(array, cv2.COLOR_RGB2GRAY)
    contrast = float(gray.std())
    blur = float(cv2.Laplacian(gray, cv2.CV_64F).var())
    brightness = float(gray.mean())
    skew = _estimate_skew_angle(gray)
    height, width = gray.shape[:2]
    block_brightness: list[float] = []
    for row in range(4):
        for column in range(4):
            top = row * height // 4
            bottom = max(top + 1, (row + 1) * height // 4)
            left = column * width // 4
            right = max(left + 1, (column + 1) * width // 4)
            block = gray[top:bottom, left:right]
            if block.size:
                block_brightness.append(float(block.max()))
    illumination_range = (
        max(block_brightness) - min(block_brightness)
        if block_brightness
        else 0.0
    )
    if min(height, width) >= 3:
        median_blurred = cv2.medianBlur(gray, 3)
        residual = np.abs(
            gray.astype(np.float32) - median_blurred.astype(np.float32)
        )
        bright_pixels = gray > max(0.0, float(np.percentile(gray, 60)))
        noise = (
            float(np.median(residual[bright_pixels]))
            if bool(np.any(bright_pixels))
            else 0.0
        )
    else:
        noise = 0.0
    issues: list[str] = []
    if contrast < 28.0:
        issues.append("low_contrast")
    if blur < 45.0:
        issues.append("blurred")
    if abs(skew) >= 0.8:
        issues.append("skewed")
    if illumination_range >= 22.0:
        issues.append("uneven_illumination")
    if noise >= 3.0:
        issues.append("noisy")
    if min(rgb.width, rgb.height) < 720:
        issues.append("low_resolution")
    if brightness < 45.0 or brightness > 252.0:
        issues.append("poor_exposure")
    return {
        "width": rgb.width,
        "height": rgb.height,
        "contrast": round(contrast, 3),
        "blur_score": round(blur, 3),
        "brightness": round(brightness, 3),
        "skew_angle": skew,
        "illumination_range": round(illumination_range, 3),
        "noise_score": round(noise, 3),
        "issues": issues,
        "needs_enhancement": bool(issues),
    }


def preprocess_ocr_image(image) -> tuple[Any, dict[str, Any]]:
    import cv2
    import numpy as np
    from PIL import Image

    rgb = image.convert("RGB")
    quality_before = analyze_image_quality(rgb)
    if min(rgb.width, rgb.height) < 8:
        return rgb.copy(), {
            "applied": False,
            "steps": [],
            "quality_before": quality_before,
            "quality_after": quality_before,
        }
    array = np.asarray(rgb)
    gray = cv2.cvtColor(array, cv2.COLOR_RGB2GRAY)
    steps: list[str] = []

    if min(rgb.width, rgb.height) < 900:
        scale = min(2.0, 1400.0 / max(1, min(rgb.width, rgb.height)))
        if scale > 1.05:
            gray = cv2.resize(
                gray,
                None,
                fx=scale,
                fy=scale,
                interpolation=cv2.INTER_CUBIC,
            )
            steps.append(f"upscale:{scale:.2f}x")

    denoised = cv2.bilateralFilter(gray, 5, 35, 35)
    steps.append("bilateral_denoise")
    clahe = cv2.createCLAHE(clipLimit=2.0, tileGridSize=(8, 8)).apply(
        denoised
    )
    steps.append("clahe_contrast")
    minimum_side = min(clahe.shape[:2])
    max_kernel = max(3, min(51, minimum_side - 1))
    kernel = max(3, min(max_kernel, max(15, (minimum_side // 18) | 1)))
    if kernel % 2 == 0:
        kernel = max(1, kernel - 1)
    background = cv2.medianBlur(clahe, kernel)
    normalized = cv2.divide(clahe, background, scale=250)
    steps.append("background_normalize")
    blurred = cv2.GaussianBlur(normalized, (0, 0), 1.2)
    sharpened = cv2.addWeighted(normalized, 1.6, blurred, -0.6, 0)
    steps.append("unsharp_mask")

    skew = float(quality_before.get("skew_angle") or 0.0)
    if 0.3 <= abs(skew) <= 12.0:
        height, width = sharpened.shape[:2]
        matrix = cv2.getRotationMatrix2D((width / 2, height / 2), skew, 1.0)
        sharpened = cv2.warpAffine(
            sharpened,
            matrix,
            (width, height),
            flags=cv2.INTER_CUBIC,
            borderMode=cv2.BORDER_CONSTANT,
            borderValue=255,
        )
        steps.append(f"deskew:{skew:.2f}deg")

    enhanced = Image.fromarray(sharpened).convert("RGB")
    quality_after = analyze_image_quality(enhanced)
    return enhanced, {
        "applied": True,
        "steps": steps,
        "quality_before": quality_before,
        "quality_after": quality_after,
    }


def reconstruct_ocr_tables(
    lines: list[dict[str, Any]],
    *,
    width: int,
    height: int,
) -> dict[str, Any]:
    if len(lines) < 3:
        return {"tables": [], "markdown": "", "row_count": 0}
    ordered = sorted(
        (
            line
            for line in lines
            if str(line.get("text") or "").strip()
        ),
        key=lambda item: (
            float(item.get("y") or 0),
            float(item.get("x") or 0),
        ),
    )
    heights = [
        float(line.get("height") or 0)
        for line in ordered
        if float(line.get("height") or 0) > 0
    ]
    median_height = statistics.median(heights) if heights else 24.0
    y_tolerance = max(8.0, median_height * 0.6)
    grouped_rows: list[list[dict[str, Any]]] = []
    for line in ordered:
        y = float(line.get("y") or 0)
        if grouped_rows:
            current_y = statistics.mean(
                float(item.get("y") or 0) for item in grouped_rows[-1]
            )
            if abs(y - current_y) <= y_tolerance:
                grouped_rows[-1].append(line)
                continue
        grouped_rows.append([line])

    candidate_rows = [
        sorted(row, key=lambda item: float(item.get("x") or 0))
        for row in grouped_rows
        if len(row) >= 2
    ]
    if len(candidate_rows) < 3:
        return {"tables": [], "markdown": "", "row_count": 0}

    sequences: list[list[list[dict[str, Any]]]] = []
    current_sequence: list[list[dict[str, Any]]] = []
    max_gap = max(120.0, median_height * 4.5)
    for row in candidate_rows:
        if not current_sequence:
            current_sequence = [row]
            continue
        previous_y = statistics.mean(
            float(item.get("y") or 0) for item in current_sequence[-1]
        )
        current_y = statistics.mean(
            float(item.get("y") or 0) for item in row
        )
        if current_y - previous_y <= max_gap:
            current_sequence.append(row)
        else:
            if len(current_sequence) >= 3:
                sequences.append(current_sequence)
            current_sequence = [row]
    if len(current_sequence) >= 3:
        sequences.append(current_sequence)

    tables: list[dict[str, Any]] = []
    for sequence in sequences:
        header = max(sequence[:2], key=len)
        centers = [float(item.get("x") or 0) for item in header]
        column_count = len(centers)
        if column_count < 2:
            continue
        matrix: list[list[str]] = []
        alignment_threshold = max(80.0, float(width or 0) * 0.14)
        for row in sequence:
            cells = [""] * column_count
            for item in row:
                x = float(item.get("x") or 0)
                index = min(
                    range(column_count),
                    key=lambda position: abs(centers[position] - x),
                )
                if abs(centers[index] - x) > alignment_threshold:
                    continue
                text = str(item.get("text") or "").strip()
                cells[index] = (
                    f"{cells[index]} {text}".strip()
                    if cells[index]
                    else text
                )
            if sum(bool(cell) for cell in cells) >= 2:
                matrix.append(cells)
        if len(matrix) >= 3:
            tables.append(
                {
                    "rows": matrix,
                    "row_count": len(matrix),
                    "column_count": column_count,
                }
            )

    markdown_parts: list[str] = []
    for table in tables:
        rows = table["rows"]
        header = rows[0]
        markdown_parts.append(
            "| " + " | ".join(cell.replace("|", "/") for cell in header) + " |"
        )
        markdown_parts.append(
            "| " + " | ".join("---" for _ in header) + " |"
        )
        for row in rows[1:]:
            markdown_parts.append(
                "| " + " | ".join(cell.replace("|", "/") for cell in row) + " |"
            )
    return {
        "tables": tables,
        "markdown": "\n".join(markdown_parts),
        "row_count": sum(table["row_count"] for table in tables),
    }


def extract_ocr_fields(lines: list[dict[str, Any]]) -> dict[str, str]:
    fields: dict[str, str] = {}
    for line in sorted(
        lines,
        key=lambda item: (
            float(item.get("y") or 0),
            float(item.get("x") or 0),
        ),
    ):
        text = str(line.get("text") or "").strip()
        match = re.match(r"^([^：:]{1,40})[：:]\s*(.+)$", text)
        if match is None:
            continue
        key = match.group(1).strip()
        value = match.group(2).strip()
        if key and value and key not in fields:
            fields[key] = value
    return fields
