# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from .database import current_space_id, get_db
from .structured_profile import StructuredProfileValidationError
from .structured_profile_service import (
    copy_structured_profile,
    create_structured_profile,
    get_structured_profile,
    list_structured_profiles,
    update_structured_profile,
)


router = APIRouter(
    prefix="/api/structured-parse-profiles",
    tags=["structured-parse-profiles"],
)


class StructuredProfileCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    description: str = Field(default="", max_length=4000)
    config: dict[str, Any] = Field(default_factory=dict)


class StructuredProfileUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    description: str | None = Field(default=None, max_length=4000)
    config: dict[str, Any] | None = None


class StructuredProfileCopyRequest(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    description: str = Field(default="", max_length=4000)
    version: int = Field(default=0, ge=0)


class StructuredProfileValidateRequest(BaseModel):
    config: dict[str, Any] = Field(default_factory=dict)


def _actor(request: Request) -> str:
    caller = getattr(request.state, "caller", None)
    return str(getattr(caller, "subject", "") or "").strip() or "system:data-ingestion"


def _raise_profile_error(error: Exception) -> None:
    if isinstance(error, LookupError):
        raise HTTPException(status_code=404, detail=str(error)) from error
    if isinstance(error, (StructuredProfileValidationError, ValueError)):
        raise HTTPException(status_code=400, detail=str(error)) from error
    raise error


@router.get("")
def list_profiles(
    request: Request,
    q: str = Query(default="", max_length=200),
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    return list_structured_profiles(
        db,
        space_id=current_space_id(request),
        query=q,
    )


@router.post("")
def create_profile(
    payload: StructuredProfileCreateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        result = create_structured_profile(
            db,
            space_id=current_space_id(request),
            name=payload.name,
            description=payload.description,
            config=payload.config,
            created_by=_actor(request),
        )
    except Exception as error:
        db.rollback()
        _raise_profile_error(error)
    db.commit()
    return result


@router.post("/validate")
def validate_profile(
    payload: StructuredProfileValidateRequest,
) -> dict[str, Any]:
    from .structured_profile import StructuredParseProfileSpec

    try:
        spec = StructuredParseProfileSpec.from_value(payload.config)
    except Exception as error:
        _raise_profile_error(error)
    checksum = spec.compute_checksum()
    return {
        "valid": True,
        "checksum": checksum,
        "normalized_config": spec.with_metadata(
            version=0,
            checksum=checksum,
        ).to_dict(),
    }


@router.get("/{profile_id}")
def get_profile(
    profile_id: str,
    version: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        return get_structured_profile(
            db,
            profile_id=profile_id,
            version=version,
        )
    except Exception as error:
        _raise_profile_error(error)


@router.put("/{profile_id}")
def update_profile(
    profile_id: str,
    payload: StructuredProfileUpdateRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        result = update_structured_profile(
            db,
            profile_id=profile_id,
            name=payload.name,
            description=payload.description,
            config=payload.config,
            created_by=_actor(request),
        )
    except Exception as error:
        db.rollback()
        _raise_profile_error(error)
    db.commit()
    return result


@router.post("/{profile_id}/copy")
def copy_profile(
    profile_id: str,
    payload: StructuredProfileCopyRequest,
    request: Request,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        result = copy_structured_profile(
            db,
            profile_id=profile_id,
            name=payload.name,
            description=payload.description,
            version=payload.version,
            created_by=_actor(request),
        )
    except Exception as error:
        db.rollback()
        _raise_profile_error(error)
    db.commit()
    return result

