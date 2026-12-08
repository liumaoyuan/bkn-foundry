# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

import unittest
from unittest import mock

from app.agent_batch_worker import main


class AgentBatchWorkerTest(unittest.TestCase):
    def test_worker_initializes_control_database_before_running_plan(self) -> None:
        with (
            mock.patch("app.agent_batch_worker.sys.argv", ["worker", "plan-1", "space-1"]),
            mock.patch(
                "app.agent_batch_worker.initialize_control_database_for_worker"
            ) as initialize,
            mock.patch("app.agent_batch_worker.run_batch_plan_job") as run,
        ):
            self.assertEqual(main(), 0)

        initialize.assert_called_once_with()
        run.assert_called_once_with("plan-1", "space-1")

    def test_worker_rejects_missing_arguments_before_initializing(self) -> None:
        with (
            mock.patch("app.agent_batch_worker.sys.argv", ["worker"]),
            mock.patch(
                "app.agent_batch_worker.initialize_control_database_for_worker"
            ) as initialize,
        ):
            self.assertEqual(main(), 2)

        initialize.assert_not_called()


if __name__ == "__main__":
    unittest.main()
