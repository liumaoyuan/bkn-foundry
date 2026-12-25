from __future__ import annotations


# A pipeline declares the dataset families it can write to.  ``mixed`` datasets
# are handled separately and always accept a compatible pipeline.
PIPELINE_TARGET_DATASET_TYPES: dict[str, tuple[str, ...]] = {
    "tabular_standard": ("tabular",),
    "structured_standard": ("tabular",),
    "document_standard": ("document",),
    "media_standard": ("media",),
    "ocr_standard": ("ocr", "document", "media"),
    "report_graph_standard": ("document",),
}


def pipeline_target_dataset_types(template_code: str) -> list[str]:
    return list(PIPELINE_TARGET_DATASET_TYPES.get(str(template_code or "").strip(), ()))


def dataset_type_supports_pipeline(dataset_type: str, template_code: str) -> bool:
    normalized_dataset_type = str(dataset_type or "").strip().lower()
    if normalized_dataset_type in {"", "mixed"}:
        return True
    target_types = PIPELINE_TARGET_DATASET_TYPES.get(str(template_code or "").strip())
    # Custom or future pipelines without capability metadata remain allowed
    # until the file-level validation can determine compatibility.
    return target_types is None or normalized_dataset_type in target_types
