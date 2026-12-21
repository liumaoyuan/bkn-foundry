# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

import unittest
from unittest.mock import patch

from fastapi import FastAPI, HTTPException
from starlette.testclient import TestClient
from starlette.requests import Request

from app.agent_api import current_access_token
from app.agent_runtime import _authorize_tool_call
from app.auth import (
    PlatformAuthMiddleware,
    error_response,
    required_operation,
)
from app.auth import CallerIdentity
from app.report_graph.security import require_internal_business_actor


def request(method: str, path: str) -> Request:
    return Request(
        {
            "type": "http",
            "method": method,
            "path": path,
            "headers": [],
            "query_string": b"",
            "scheme": "http",
            "server": ("testserver", 80),
            "client": ("testclient", 50000),
        }
    )


class DataIngestionAuthTest(unittest.TestCase):
    def test_required_operation_uses_platform_permission_surface(self) -> None:
        self.assertEqual(required_operation(request("GET", "/api/datasets")), "view")
        self.assertEqual(required_operation(request("POST", "/api/runs")), "create")
        self.assertEqual(
            required_operation(request("POST", "/api/runs/excel-sheets")),
            "create",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/uploads/inspect")),
            "view",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/agent/sessions")),
            "agent_use",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/agent/batches/plan-1/execute")),
            "create",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/agent/batches/plan-1/retry")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/auto-scan/jobs")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("PUT", "/api/sources/source-1")),
            "modify",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/sources/source-1/test")),
            "modify",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/source-routes/plan")),
            "view",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/source-routes")),
            "modify",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/spaces")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/spaces/test-connection")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("DELETE", "/api/spaces/space-1")),
            "delete",
        )
        self.assertEqual(
            required_operation(request("DELETE", "/api/datasets/dataset-1")),
            "view",
        )
        self.assertEqual(
            required_operation(
                request(
                    "POST",
                    "/api/datasets/dataset-1/tables/table-1/records/delete",
                )
            ),
            "view",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/instance-mounts")),
            "modify",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/instance-mounts/batch")),
            "modify",
        )
        self.assertEqual(
            required_operation(
                request(
                    "GET",
                    "/api/instance-mounts/by-instance",
                )
            ),
            "view",
        )
        self.assertEqual(
            required_operation(request("GET", "/api/bootstrap/status")),
            "view",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/bootstrap/test")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("POST", "/api/bootstrap/control-database")),
            "task_manage",
        )
        self.assertEqual(
            required_operation(request("GET", "/api/data-assets/tasks")),
            "view",
        )
        self.assertEqual(
            required_operation(
                request("POST", "/api/data-assets/report-extraction-batches")
            ),
            "create",
        )
        self.assertEqual(
            required_operation(
                request(
                    "POST",
                    "/api/data-assets/tasks/report_extraction/run-1/cancel",
                )
            ),
            "task_manage",
        )

    def test_error_response_has_unified_contract_and_trace_headers(self) -> None:
        response = error_response(403, "FORBIDDEN", "denied", "trace-1")

        self.assertEqual(response.status_code, 403)
        self.assertEqual(
            response.body.decode(),
            '{"error_code":"FORBIDDEN","message":"denied","trace_id":"trace-1"}',
        )
        self.assertEqual(response.headers["x-trace-id"], "trace-1")
        self.assertEqual(response.headers["x-request-id"], "trace-1")

    def test_agent_requires_an_access_token_when_auth_is_enabled(self) -> None:
        incoming = request("POST", "/api/agent/sessions")
        incoming.state.caller = CallerIdentity(
            subject="alice",
            client_id="studio",
            account_type="user",
            trace_id="trace-1",
        )

        with patch("app.agent_api.AUTH_ENABLED", True):
            with self.assertRaises(HTTPException) as raised:
                current_access_token(incoming)

        self.assertEqual(raised.exception.status_code, 401)

    def test_internal_agent_request_carries_the_session_owner(self) -> None:
        with patch("app.auth.INTERNAL_SERVICE_TOKEN", "internal-secret"):
            app = FastAPI()

            @app.get("/actor")
            def actor(request: Request) -> dict[str, str]:
                caller = request.state.caller
                return {
                    "subject": caller.subject,
                    "account_type": caller.account_type,
                    "access_token": caller.access_token,
                }

            app.add_middleware(PlatformAuthMiddleware)
            response = TestClient(app).get(
                "/actor",
                headers={
                    "x-data-ingestion-internal-token": "internal-secret",
                    "x-data-ingestion-actor-subject": "alice",
                    "x-data-ingestion-actor-access-token": "user-token",
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "subject": "alice",
                "account_type": "user",
                "access_token": "user-token",
            },
        )

    def test_internal_request_carries_trusted_roles_and_admin_flag(self) -> None:
        with patch("app.auth.INTERNAL_SERVICE_TOKEN", "internal-secret"):
            app = FastAPI()

            @app.get("/actor")
            def actor(request: Request) -> dict[str, object]:
                caller = request.state.caller
                return {
                    "roles": list(caller.roles),
                    "permissions": list(caller.permissions),
                    "is_admin": caller.is_admin,
                }

            app.add_middleware(PlatformAuthMiddleware)
            response = TestClient(app).get(
                "/actor",
                headers={
                    "x-data-ingestion-internal-token": "internal-secret",
                    "x-data-ingestion-actor-subject": "admin",
                    "x-data-ingestion-actor-roles": "admin,auditor",
                    "x-data-ingestion-actor-permissions": "data_ingestion:audit",
                    "x-data-ingestion-actor-admin": "true",
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "roles": ["admin", "auditor"],
                "permissions": ["data_ingestion:audit"],
                "is_admin": True,
            },
        )

    def test_internal_report_import_requires_business_actor_subject(self) -> None:
        with patch("app.auth.INTERNAL_SERVICE_TOKEN", "internal-secret"):
            app = FastAPI()

            @app.get("/import")
            def import_report(request: Request) -> dict[str, str]:
                require_internal_business_actor(request)
                return {"owner": request.state.caller.subject}

            app.add_middleware(PlatformAuthMiddleware)
            client = TestClient(app)
            missing = client.get(
                "/import",
                headers={
                    "x-data-ingestion-internal-token": "internal-secret",
                },
            )
            attributed = client.get(
                "/import",
                headers={
                    "x-data-ingestion-internal-token": "internal-secret",
                    "x-data-ingestion-actor-subject": "analyst-1",
                },
            )

        self.assertEqual(missing.status_code, 400)
        self.assertIn(
            "x-data-ingestion-actor-subject",
            missing.json()["detail"],
        )
        self.assertEqual(attributed.status_code, 200)
        self.assertEqual(attributed.json(), {"owner": "analyst-1"})


class AgentToolPermissionTest(unittest.IsolatedAsyncioTestCase):
    async def test_tool_permission_denial_is_enforced(self) -> None:
        with (
            patch("app.agent_runtime.AUTH_ENABLED", True),
            patch(
                "app.agent_runtime.introspect_token",
                return_value=("alice", "studio"),
            ),
            patch(
                "app.agent_runtime.check_permission",
                return_value=False,
            ) as permission,
        ):
            with self.assertRaisesRegex(PermissionError, "create"):
                await _authorize_tool_call("token", "ingest_batch")
        permission.assert_awaited_once_with("alice", "create")

    async def test_local_memory_tool_does_not_require_remote_permission(self) -> None:
        with (
            patch("app.agent_runtime.AUTH_ENABLED", True),
            patch("app.agent_runtime.introspect_token") as introspect,
        ):
            await _authorize_tool_call("", "remember_memory")
        introspect.assert_not_called()
