# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest

from app.catalog_reliability import (
    apply_disable_actions,
    build_reconciliation_dry_run,
    resource_identity,
)


class CatalogReliabilityAuditTest(unittest.TestCase):
    def test_dry_run_separates_internal_stale_and_user_resources(self) -> None:
        snapshot = {
            "database": "bkn",
            "schemas": {
                "bkn": {
                    "tables": ["di_records_orders", "datasets"],
                    "views": [],
                }
            },
        }
        report = build_reconciliation_dry_run(
            snapshot,
            [
                {
                    "id": "internal",
                    "name": "bkn.datasets",
                    "status": "active",
                    "built_in": False,
                },
                {
                    "id": "stale",
                    "name": "test.customers",
                    "status": "stale",
                    "built_in": False,
                },
                {
                    "id": "user",
                    "name": "bkn.di_records_orders",
                    "status": "active",
                    "built_in": False,
                },
                {
                    "id": "built-in",
                    "name": "bkn.datasets",
                    "status": "active",
                    "built_in": True,
                },
            ],
        )

        self.assertEqual(report["counts"]["internal"], 2)
        self.assertEqual(report["counts"]["stale"], 1)
        self.assertEqual(report["counts"]["active"], 1)
        self.assertEqual(
            {item["resource_id"] for item in report["actions"]},
            {"internal", "stale"},
        )

    def test_incomplete_discovery_never_proposes_stale_cleanup(self) -> None:
        report = build_reconciliation_dry_run(
            {"database": "bkn", "schemas": {"bkn": {"tables": [], "views": []}}},
            [{"id": "orders", "name": "bkn.orders"}],
            discovery_complete=False,
        )

        self.assertEqual(report["counts"]["unknown"], 1)
        self.assertEqual(report["actions"], [])

    def test_cleanup_calls_only_reported_resource_ids(self) -> None:
        disabled: list[str] = []
        result = apply_disable_actions(
            {
                "actions": [
                    {"action": "disable_resource", "resource_id": "a"},
                    {"action": "disable_resource", "resource_id": "b"},
                ]
            },
            disabled.append,
        )

        self.assertEqual(result, ["a", "b"])
        self.assertEqual(disabled, ["a", "b"])

    def test_identity_uses_qualified_resource_name(self) -> None:
        self.assertEqual(
            resource_identity(
                {"name": "test.customers"},
                default_schema="bkn",
            ),
            ("test", "customers"),
        )


if __name__ == "__main__":
    unittest.main()
