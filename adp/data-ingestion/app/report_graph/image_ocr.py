from __future__ import annotations

import threading
from typing import Any

from ..config import (
    RAPID_OCR_ENABLED,
    RAPID_OCR_INTER_OP_THREADS,
    RAPID_OCR_INTRA_OP_THREADS,
    RAPID_OCR_MAX_SIDE_LEN,
    RAPID_OCR_TEXT_SCORE,
)

_ENGINE: Any = None
_ENGINE_LOCK = threading.Lock()
_INFERENCE_LOCK = threading.Lock()


def _rapidocr_engine() -> Any:
    global _ENGINE
    if _ENGINE is not None:
        return _ENGINE
    with _ENGINE_LOCK:
        if _ENGINE is None:
            from rapidocr import RapidOCR

            _ENGINE = RapidOCR(
                params={
                    "Global.log_level": "error",
                    "Global.text_score": RAPID_OCR_TEXT_SCORE,
                    "Global.max_side_len": RAPID_OCR_MAX_SIDE_LEN,
                    "Global.return_word_box": False,
                    "EngineConfig.onnxruntime.intra_op_num_threads": (
                        RAPID_OCR_INTRA_OP_THREADS
                    ),
                    "EngineConfig.onnxruntime.inter_op_num_threads": (
                        RAPID_OCR_INTER_OP_THREADS
                    ),
                }
            )
    return _ENGINE


def rapidocr_output_to_lines(
    *,
    boxes: Any,
    texts: Any,
    scores: Any,
    text_score: float = RAPID_OCR_TEXT_SCORE,
) -> list[dict[str, Any]]:
    lines: list[dict[str, Any]] = []
    if boxes is None or texts is None or scores is None:
        return lines
    for box, raw_text, raw_score in zip(boxes, texts, scores):
        text = str(raw_text or "").strip()
        try:
            score = float(raw_score)
        except (TypeError, ValueError):
            score = 0.0
        if not text or score < text_score:
            continue
        points = list(box)
        if len(points) < 2:
            continue
        xs = [float(point[0]) for point in points]
        ys = [float(point[1]) for point in points]
        left, right = min(xs), max(xs)
        top, bottom = min(ys), max(ys)
        width = max(1.0, right - left)
        height = max(1.0, bottom - top)
        lines.append(
            {
                "text": text,
                "x": left + width / 2,
                "y": top + height / 2,
                "width": width,
                "height": height,
                "score": score,
                "source": "rapidocr",
            }
        )
    return lines


def rapidocr_lines(image: Any) -> list[dict[str, Any]]:
    if not RAPID_OCR_ENABLED:
        return []
    engine = _rapidocr_engine()
    with _INFERENCE_LOCK:
        result = engine(image, return_word_box=False)
    return rapidocr_output_to_lines(
        boxes=getattr(result, "boxes", None),
        texts=getattr(result, "txts", None),
        scores=getattr(result, "scores", None),
    )
