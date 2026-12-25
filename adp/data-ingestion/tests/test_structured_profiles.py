# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from sqlalchemy import select

from app.database import SessionLocal, init_database
from app.models import StructuredParseProfileVersion
from app.structured_profile import StructuredProfileValidationError
from app.structured_profile_service import (
    copy_structured_profile,
    create_structured_profile,
    get_structured_profile,
    resolve_structured_profile,
    update_structured_profile,
)


class StructuredProfileServiceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def test_profile_versions_are_immutable_and_copyable(self) -> None:
        db = SessionLocal()
        try:
            created = create_structured_profile(
                db,
                space_id="default",
                name="测试结构化 Profile",
                description="version one",
                config={
                    "format": "xml",
                    "record_path": "/root/record",
                    "collection_paths": ["tags/tag"],
                },
                created_by="tester",
            )
            db.commit()
            profile_id = created["id"]
            version_one = get_structured_profile(
                db,
                profile_id=profile_id,
                version=1,
            )
            updated = update_structured_profile(
                db,
                profile_id=profile_id,
                description="version two",
                config={
                    **version_one["config"],
                    "expand_paths": ["tags/tag"],
                },
                created_by="tester",
            )
            db.commit()
            self.assertEqual(updated["active_version"], 2)
            self.assertEqual(updated["version"], 2)
            historical = get_structured_profile(
                db,
                profile_id=profile_id,
                version=1,
            )
            self.assertEqual(
                historical["config"]["expand_paths"],
                [],
            )
            self.assertEqual(
                updated["config"]["expand_paths"],
                ["tags/tag"],
            )
            copied = copy_structured_profile(
                db,
                profile_id=profile_id,
                name="测试结构化 Profile 副本",
                created_by="tester",
            )
            db.commit()
            self.assertNotEqual(copied["id"], profile_id)
            self.assertEqual(
                copied["config"]["expand_paths"],
                ["tags/tag"],
            )
            self.assertEqual(
                db.scalar(
                    select(StructuredParseProfileVersion.version)
                    .where(
                        StructuredParseProfileVersion.profile_id
                        == profile_id,
                        StructuredParseProfileVersion.version == 2,
                    )
                ),
                2,
            )
            resolved_id, resolved_version, checksum, spec = (
                resolve_structured_profile(
                    db,
                    profile_id=profile_id,
                    version=1,
                )
            )
            self.assertEqual(resolved_id, profile_id)
            self.assertEqual(resolved_version, 1)
            self.assertTrue(checksum.startswith("sp-v1:"))
            self.assertEqual(spec.expand_paths, ())
        finally:
            db.close()

    def test_invalid_profile_reports_actionable_error(self) -> None:
        db = SessionLocal()
        try:
            with self.assertRaises(StructuredProfileValidationError):
                create_structured_profile(
                    db,
                    space_id="default",
                    name="无效 Profile",
                    description="",
                    config={
                        "format": "tsv",
                        "header_mode": "manual",
                    },
                    created_by="tester",
                )
            db.rollback()
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()

