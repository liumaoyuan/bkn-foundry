from __future__ import annotations

import json
import unittest

import httpx
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import Base
from app.report_graph import models as _report_graph_models  # noqa: F401
from app.report_graph.model_adapter import OpenAICompatibleStructuredRunner
from app.report_graph.rules import create_rule_profile, resolve_rule_profile


SPACE_ID = "user-rule-selection-test"
ACTIVE_MARKER = "ACTIVE-RULE-MARKER-20261207"
REQUESTED_MARKER = "REQUESTED-RULE-MARKER-20261207"
DEFAULT_MARKER = "海空情报文默认抽取方案"


class UserRuleSelectionPriorityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()

    def tearDown(self) -> None:
        self.db.close()
        self.engine.dispose()

    def test_no_explicit_rule_uses_default_while_explicit_rule_is_honored(self) -> None:
        other = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="当前启用规则",
            file_name="active.md",
            media_type="text/markdown",
            content=f"# 当前规则\n{ACTIVE_MARKER}",
            created_by="analyst",
        )
        requested = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="本次明确指定规则",
            file_name="requested.md",
            media_type="text/markdown",
            content=f"# 明确指定规则\n{REQUESTED_MARKER}",
            created_by="analyst",
        )
        self.db.commit()

        default_selection = resolve_rule_profile(self.db, space_id=SPACE_ID)
        explicit_selection = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=requested.id,
        )

        self.assertEqual(default_selection.source, "default")
        self.assertEqual(default_selection.rule_profile_id, "")
        self.assertIn(DEFAULT_MARKER, default_selection.content)
        self.assertNotEqual(default_selection.rule_profile_id, other.id)
        self.assertFalse(requested.active)
        self.assertEqual(explicit_selection.rule_profile_id, requested.id)
        self.assertEqual(explicit_selection.source, "user")
        self.assertIn(REQUESTED_MARKER, explicit_selection.content)
        self.assertNotIn(ACTIVE_MARKER, explicit_selection.content)
        self.assertNotIn(DEFAULT_MARKER, explicit_selection.content)

    def test_explicit_rule_is_the_only_business_rule_sent_to_the_model(self) -> None:
        other = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="当前启用规则",
            file_name="active.md",
            media_type="text/markdown",
            content=f"# 当前规则\n{ACTIVE_MARKER}",
            created_by="analyst",
        )
        requested = create_rule_profile(
            self.db,
            space_id=SPACE_ID,
            name="本次明确指定规则",
            file_name="requested.md",
            media_type="text/markdown",
            content=f"# 明确指定规则\n{REQUESTED_MARKER}",
            created_by="analyst",
        )
        self.db.commit()
        selection = resolve_rule_profile(
            self.db,
            space_id=SPACE_ID,
            profile_id=requested.id,
        )
        captured: dict[str, object] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["payload"] = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "mentions": [],
                                        "relations": [],
                                        "events": [],
                                    }
                                )
                            }
                        }
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        runner = OpenAICompatibleStructuredRunner(
            access_token="test-token",
            model_id="test-model-id",
            model_name="test-model-name",
            rules=selection.content,
            client=client,
        )
        try:
            runner("待抽取文本", {"type": "object"})
        finally:
            client.close()

        payload = captured["payload"]
        assert isinstance(payload, dict)
        messages = payload["messages"]
        assert isinstance(messages, list)
        system_prompt = messages[0]["content"]
        self.assertIn(REQUESTED_MARKER, system_prompt)
        self.assertNotIn(ACTIVE_MARKER, system_prompt)
        self.assertNotIn(DEFAULT_MARKER, system_prompt)
        self.assertNotEqual(other.id, requested.id)


if __name__ == "__main__":
    unittest.main()
