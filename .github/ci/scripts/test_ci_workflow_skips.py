#!/usr/bin/env python3
"""Regression tests for the CI workflow skip policies."""

from pathlib import Path
import sys
import unittest

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_ci_workflow_skips import check_skip_conditions  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]


class CiWorkflowSkipsTest(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())

    def errors(self):
        return check_skip_conditions(self.workflow)

    def test_current_workflow(self):
        self.assertEqual(self.errors(), [])

    def test_missing_fork_pr_skip_guard(self):
        del self.workflow["jobs"]["unit-test"]["if"]
        self.assertTrue(
            any("job `unit-test` must carry exactly" in error for error in self.errors())
        )

    def test_missing_upstream_push_guard(self):
        del self.workflow["jobs"]["format-check"]["if"]
        self.assertTrue(
            any(
                "job `format-check` must carry exactly" in error
                for error in self.errors()
            )
        )

    def test_unskipped_job_needs_skipped_job(self):
        self.workflow["jobs"]["format-check"]["needs"] = "unit-test"
        self.assertIn(
            "  - job `format-check` is not in FORK_PR_SKIPPED_JOBS but needs "
            "['unit-test']; GitHub would skip it with them",
            self.errors(),
        )

    def test_push_branches_allowlist_rejected(self):
        triggers = self.workflow.get("on", self.workflow.get(True))
        triggers["push"]["branches"] = ["main"]
        self.assertTrue(
            any("must not restrict `branches`" in error for error in self.errors())
        )


if __name__ == "__main__":
    unittest.main()
