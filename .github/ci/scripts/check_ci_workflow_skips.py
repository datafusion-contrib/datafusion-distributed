#!/usr/bin/env python3
"""
Validate the job-level skip conditions and trigger configuration in ci.yml.

Every job in ci.yml skips upstream pushes to branches other than `main`, so
enabling `on.push` for forks does not duplicate upstream branch `pull_request`
runs. Jobs in FORK_PR_SKIPPED_JOBS also skip fork pull requests to `main`,
leaving fast lint and workflow checks running upstream while the fork runs the
full suite. A new job therefore runs on fork pull requests by default, and
changing the skipped set is a deliberate edit to both files.
"""

from pathlib import Path
import sys

import yaml

CI_WORKFLOW = "ci.yml"

UPSTREAM_NON_MAIN_PUSH = (
    "github.event_name == 'push'"
    " && github.repository == 'datafusion-contrib/datafusion-distributed'"
    " && github.ref != 'refs/heads/main'"
)

FORK_PULL_REQUEST = (
    "github.event_name == 'pull_request'"
    " && github.event.pull_request.head.repo.fork"
    " && github.base_ref == 'main'"
)

FORK_PR_SKIPPED_JOBS = frozenset(
    {
        "build",
        "chaos-test",
        "clickbench-correctness-test",
        "clickbench-plans-test",
        "clippy",
        "iceberg-test",
        "tpcds-correctness-test",
        "tpcds-plans-test",
        "tpch-correctness-test",
        "tpch-plans-test",
        "tpch-sorted-correctness-test",
        "tpch-sorted-plans-test",
        "unit-test",
    }
)


def expected_condition(job):
    """Return the exact job-level `if:` required for `job`."""
    clauses = [UPSTREAM_NON_MAIN_PUSH]
    if job in FORK_PR_SKIPPED_JOBS:
        clauses.append(FORK_PULL_REQUEST)
    return "${{ " + " && ".join(f"!({clause})" for clause in clauses) + " }}"


def job_needs(config):
    needs = config.get("needs") or []
    return [needs] if isinstance(needs, str) else list(needs)


def workflow_triggers(workflow):
    triggers = workflow.get("on")
    if triggers is None:
        triggers = workflow.get(True)
    return triggers if isinstance(triggers, dict) else {}


def check_skip_conditions(workflow):
    """Return problems found in ci.yml's triggers, skip conditions, and dependencies."""
    errors = []
    triggers = workflow_triggers(workflow)
    push_trigger = triggers.get("push")
    if "push" not in triggers:
        errors.append(
            f"  - {CI_WORKFLOW} must trigger on `push` so forks run CI on branch pushes"
        )
    elif isinstance(push_trigger, dict) and "branches" in push_trigger:
        errors.append(
            f"  - `on.push` in {CI_WORKFLOW} must not restrict `branches`, or fork "
            "feature branches will not run CI"
        )
    if "pull_request" not in triggers:
        errors.append(f"  - {CI_WORKFLOW} must trigger on `pull_request`")
    if "merge_group" not in triggers:
        errors.append(f"  - {CI_WORKFLOW} must trigger on `merge_group`")

    jobs = {
        key: config
        for key, config in (workflow.get("jobs") or {}).items()
        if isinstance(config, dict)
    }

    for job in sorted(FORK_PR_SKIPPED_JOBS - set(jobs)):
        errors.append(
            f"  - job `{job}` is listed in FORK_PR_SKIPPED_JOBS "
            f"but does not exist in {CI_WORKFLOW}"
        )

    for job, config in sorted(jobs.items()):
        expected = expected_condition(job)
        found = config.get("if")
        if found != expected:
            errors.append(
                f"  - job `{job}` must carry exactly `if: {expected}`, "
                f"found {found!r}"
            )

    for job, config in sorted(jobs.items()):
        if job in FORK_PR_SKIPPED_JOBS:
            continue
        blocked = sorted(set(job_needs(config)) & FORK_PR_SKIPPED_JOBS)
        if blocked:
            errors.append(
                f"  - job `{job}` is not in FORK_PR_SKIPPED_JOBS but needs "
                f"{blocked}; GitHub would skip it with them"
            )

    return errors


def main():
    repo_root = Path(__file__).resolve().parents[3]
    with (repo_root / ".github" / "workflows" / CI_WORKFLOW).open() as workflow_file:
        workflow = yaml.safe_load(workflow_file)

    errors = check_skip_conditions(workflow)
    if errors:
        print(f"ERROR: Problems found with skip conditions in {CI_WORKFLOW}:\n")
        print("\n".join(errors))
        print()
        sys.exit(1)

    print(
        f"OK: {CI_WORKFLOW} skips exactly {len(FORK_PR_SKIPPED_JOBS)} jobs "
        "on pull requests from forks to main."
    )


if __name__ == "__main__":
    main()
