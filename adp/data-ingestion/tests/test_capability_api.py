# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from uuid import uuid4

from sqlalchemy import select

from app.capability_api import router
from app.capability_api import (
    create_mcp_tool,
    create_skill,
    delete_mcp_tool,
    delete_skill,
    update_skill,
)
from app.database import SessionLocal, init_database, load_pipeline_template
from app.models import (
    McpToolDefinition,
    PipelineTemplate,
    SkillDefinition,
)
from app.schemas import (
    McpToolCreate,
    SkillCreate,
    SkillUpdate,
)


class CapabilityApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        init_database()

    def setUp(self) -> None:
        self.db = SessionLocal()

    def tearDown(self) -> None:
        self.db.rollback()
        self.db.close()

    def test_custom_mcp_tool_crud(self) -> None:
        name = f"lookup_{uuid4().hex[:8]}"
        tool = create_mcp_tool(
            McpToolCreate(
                name=name,
                display_name="Lookup",
                description="Lookup data",
                config={
                    "url": "https://example.com/lookup",
                    "method": "POST",
                    "headers": {"Authorization": "Bearer mcp-secret"},
                },
            ),
            self.db,
        )
        self.assertFalse(tool["built_in"])
        self.assertEqual(tool["name"], name)
        stored = self.db.scalar(
            select(McpToolDefinition).where(McpToolDefinition.name == name)
        )
        self.assertIsNotNone(stored)
        self.assertNotIn("headers", tool["config"])
        self.assertNotIn("mcp-secret", str(tool))
        self.assertEqual(tool["config"]["header_names"], ["Authorization"])
        self.assertNotIn("headers", stored.config)
        self.assertIn("headers_encrypted", stored.config)
        delete_mcp_tool(tool["id"], self.db)
        self.assertIsNone(self.db.get(McpToolDefinition, tool["id"]))

    def test_custom_skill_crud(self) -> None:
        name = f"skill_{uuid4().hex[:8]}"
        skill = create_skill(
            SkillCreate(
                name=name,
                display_name="Skill",
                content="# 用户 Skill",
            ),
            self.db,
        )
        updated = update_skill(
            skill["id"],
            SkillUpdate(content="# 已更新"),
            self.db,
        )
        self.assertEqual(updated["content"], "# 已更新")
        delete_skill(skill["id"], self.db)
        self.assertIsNone(self.db.get(SkillDefinition, skill["id"]))

    def test_user_pipeline_routes_are_removed(self) -> None:
        paths = {getattr(route, "path", "") for route in router.routes}
        self.assertNotIn("/api/capabilities/pipelines", paths)
        self.assertFalse(
            any("pipeline-executions" in path for path in paths),
            paths,
        )

    def test_legacy_user_pipeline_template_is_not_loadable(self) -> None:
        code = f"user-{uuid4().hex[:8]}"
        pipeline = PipelineTemplate(
            code=code,
            name="Legacy user pipeline",
            description="",
            supported_types=["csv"],
            steps=[{"tool_name": "list_datasets"}],
            enabled=True,
        )
        self.db.add(pipeline)
        self.db.commit()
        try:
            self.assertIsNone(load_pipeline_template(code, enabled_only=False))
        finally:
            self.db.delete(pipeline)
            self.db.commit()


if __name__ == "__main__":
    unittest.main()
