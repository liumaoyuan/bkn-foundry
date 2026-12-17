from __future__ import annotations

from queue import Empty, LifoQueue
from threading import BoundedSemaphore
from typing import Any

from ..config import (
    RAPID_OCR_ENABLED,
    RAPID_OCR_INTER_OP_THREADS,
    RAPID_OCR_INTRA_OP_THREADS,
    RAPID_OCR_MAX_CONCURRENCY,
    RAPID_OCR_MAX_SIDE_LEN,
    RAPID_OCR_TEXT_SCORE,
)
from ..task_executors import ocr_call_slot
from ..runtime_metrics import increment

_ENGINE_POOL: LifoQueue = LifoQueue(maxsize=RAPID_OCR_MAX_CONCURRENCY)
_INFERENCE_SLOTS = BoundedSemaphore(RAPID_OCR_MAX_CONCURRENCY)


def _rapidocr_engine() -> Any:
    try:
        return _ENGINE_POOL.get_nowait()
    except Empty:
        pass
    from rapidocr import RapidOCR

    return RapidOCR(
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
    # RapidOCR instances own native inference state, so each concurrent call
    # leases a dedicated engine. The semaphore bounds memory/CPU usage and the
    # LIFO pool reuses initialized engines instead of reloading models.
    with ocr_call_slot(), _INFERENCE_SLOTS:
        engine = _rapidocr_engine()
        try:
            result = engine(image, return_word_box=False)
            increment("ocr_call_success")
        except Exception:
            increment("ocr_call_failed")
            raise
        finally:
            _ENGINE_POOL.put(engine)
    return rapidocr_output_to_lines(
        boxes=getattr(result, "boxes", None),
        texts=getattr(result, "txts", None),
        scores=getattr(result, "scores", None),
    )
