#!/usr/bin/env node
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { test } = require("node:test");

function loadWorkflow(name) {
  return JSON.parse(
    execFileSync(
      "python3",
      [
        "-c",
        "import json, sys, yaml; print(json.dumps(yaml.safe_load(sys.stdin)))",
      ],
      {
        input: readFileSync(path.join(__dirname, "../../workflows", name)),
        encoding: "utf8",
      }
    )
  );
}

const forkStatus = loadWorkflow("fork_ci_status.yml");
const signalWorkflow = loadWorkflow("pull_request_signal.yml");
const ciWorkflow = loadWorkflow("ci.yml");
const script = forkStatus.jobs.bridge.steps.find(
  (step) => step.with && step.with.script
).with.script;
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const bridge = new AsyncFunction(
  "github",
  "context",
  "core",
  "Date",
  "require",
  script
);
const workspaceRequire = (file) =>
  require(path.join(__dirname, "../../..", file));
const now = Date.UTC(2026, 0, 1);
class Clock extends Date {
  static now() {
    return now;
  }
}

const sha = "a".repeat(40);
const pullRequest = {
  number: 1,
  updated_at: new Date(now).toISOString(),
  head: {
    sha,
    repo: {
      owner: { login: "contributor" },
      name: "datafusion-distributed",
      fork: true,
    },
  },
  base: { ref: "main" },
};
const workflowRun = {
  head_sha: sha,
  head_branch: "feature",
  head_repository: { owner: { login: "contributor" } },
};
const run = (id, event = "push", conclusion = "success", run_attempt = 1) => ({
  id,
  event,
  conclusion,
  run_attempt,
  status: "completed",
  html_url: `https://github.com/contributor/datafusion-distributed/actions/runs/${id}`,
});
const checkFor = (workflowRunEntry) => ({
  id: 10,
  status: workflowRunEntry.status,
  conclusion: workflowRunEntry.conclusion,
  output: {
    text: JSON.stringify({
      owner: "contributor",
      repo: "datafusion-distributed",
      head_sha: sha,
      run_id: workflowRunEntry.id,
      run_attempt: workflowRunEntry.run_attempt,
    }),
  },
});

async function execute({
  check,
  runs = [],
  recordedRun,
  event = "schedule",
  workflowState = "active",
  recentPrs = [pullRequest],
  slice = [pullRequest],
  openPrs = [pullRequest],
  triggeringRun = workflowRun,
  checkCreatedMeanwhile,
  calls = [],
  totalOpenPrs,
  requestedPages = [],
}) {
  const writes = [];
  const github = {
    rest: {
      checks: {
        listForRef: async () => {
          calls.push("checks.listForRef");
          return { data: { check_runs: check ? [check] : [] } };
        },
        create: async (payload) =>
          writes.push({ method: "create", ...payload }),
        update: async (payload) =>
          writes.push({ method: "update", ...payload }),
      },
      actions: {
        listWorkflowRuns: async (params) => {
          calls.push("actions.listWorkflowRuns");
          check = checkCreatedMeanwhile ?? check;
          assert.equal(params.owner, "contributor");
          assert.equal(params.repo, "datafusion-distributed");
          assert.equal(params.workflow_id, "ci.yml");
          assert.equal(params.head_sha, sha);
          return { data: { workflow_runs: runs } };
        },
        getWorkflowRun: async () => {
          if (!recordedRun) throw new Error("Not Found");
          return { data: recordedRun };
        },
        getWorkflow: async () => ({ data: { state: workflowState } }),
      },
      pulls: {
        list: async ({ per_page, head, base, page }) => {
          if (head) {
            calls.push("pulls.list");
            assert.equal(head, "contributor:feature");
            return { data: openPrs.filter((item) => item.base.ref === base) };
          }
          if (per_page === 1) {
            const headers = totalOpenPrs
              ? {
                  link: `<https://api.github.com/pulls?page=${totalOpenPrs}>; rel="last"`,
                }
              : {};
            return { data: [pullRequest], headers };
          }
          assert.equal(per_page, 25);
          requestedPages.push(page);
          return { data: slice };
        },
      },
    },
    paginate: {
      iterator: async function* () {
        yield { data: recentPrs };
      },
    },
  };
  await bridge(
    github,
    {
      repo: { owner: "datafusion-contrib", repo: "datafusion-distributed" },
      eventName: event,
      payload: { workflow_run: triggeringRun },
    },
    { info: () => {} },
    Clock,
    workspaceRequire
  );
  return writes;
}

function assertRun(write, method, expected) {
  assert.equal(write.method, method);
  assert.equal(write.status, expected.status);
  assert.equal(write.conclusion, expected.conclusion);
  assert.equal(write.details_url, expected.html_url);
  assert.equal(JSON.parse(write.output.text).run_id, expected.id);
  assert.equal(JSON.parse(write.output.text).run_attempt, expected.run_attempt);
}

test("notification selects a newer manual run instead of a push run", async () => {
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({
    event: "workflow_run",
    runs: [latest, run(1)],
  });
  assert.equal(writes.length, 1);
  assert.equal(writes[0].name, "CI (fork)");
  assertRun(writes[0], "create", latest);
});

test("notification mirrors the pull request to main when a newer one targets another branch", async () => {
  const release = { ...pullRequest, number: 2, base: { ref: "branch-53" } };
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({
    event: "workflow_run",
    openPrs: [release, pullRequest],
    runs: [latest],
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "create", latest);
});

test("notification updates the check a commit already has instead of adding one", async () => {
  const release = { ...pullRequest, number: 2, base: { ref: "branch-53" } };
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({
    event: "workflow_run",
    check: checkFor(run(1)),
    openPrs: [release, pullRequest],
    runs: [latest],
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("notification updates a check created while it looked for the fork run", async () => {
  const latest = run(2);
  const writes = await execute({
    event: "workflow_run",
    checkCreatedMeanwhile: checkFor(run(1)),
    runs: [latest],
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("notification skips a commit that is no longer a pull request head", async () => {
  const writes = await execute({
    event: "workflow_run",
    openPrs: [
      { ...pullRequest, head: { ...pullRequest.head, sha: "b".repeat(40) } },
    ],
    runs: [run(1)],
  });
  assert.deepEqual(writes, []);
});

test("notification skips a run whose fork was deleted", async () => {
  const calls = [];
  const writes = await execute({
    event: "workflow_run",
    triggeringRun: { ...workflowRun, head_repository: null },
    runs: [run(1)],
    calls,
  });
  assert.deepEqual(writes, []);
  assert.deepEqual(calls, []);
});

const findPullRequests = require("./pull_requests_of_run.js");
const lookup = async ({ openPrs, base, triggeringRun = workflowRun }) => {
  const calls = [];
  const github = {
    rest: {
      pulls: {
        list: async (params) => {
          calls.push(params);
          return { data: openPrs };
        },
      },
    },
  };
  const context = {
    repo: { owner: "datafusion-contrib", repo: "datafusion-distributed" },
    payload: { workflow_run: triggeringRun },
  };
  const found = await findPullRequests({ github, context, base });
  return { found: found.map((item) => item.number), calls };
};

test("lookup returns the current pull requests of the branch whatever the run's commit", async () => {
  const newer = {
    ...pullRequest,
    number: 3,
    head: { ...pullRequest.head, sha: "b".repeat(40) },
  };
  const release = { ...pullRequest, number: 2, base: { ref: "branch-53" } };
  const { found, calls } = await lookup({
    openPrs: [newer, release, pullRequest],
  });
  assert.deepEqual(found, [3, 2, 1]);
  assert.deepEqual(calls, [
    {
      owner: "datafusion-contrib",
      repo: "datafusion-distributed",
      state: "open",
      head: "contributor:feature",
    },
  ]);
});

test("lookup passes the base to the API", async () => {
  const { calls } = await lookup({ openPrs: [pullRequest], base: "main" });
  assert.equal(calls[0].base, "main");
});

test("lookup returns nothing when the fork was deleted", async () => {
  const { found, calls } = await lookup({
    openPrs: [pullRequest],
    triggeringRun: { ...workflowRun, head_repository: null },
  });
  assert.deepEqual(found, []);
  assert.deepEqual(calls, []);
});

for (const conclusion of ["cancelled", "failure"]) {
  test(`sweep replaces a ${conclusion} push run with a newer manual run`, async () => {
    const previous = run(1, "push", conclusion);
    const latest = run(2, "workflow_dispatch");
    const writes = await execute({
      check: checkFor(previous),
      recordedRun: previous,
      runs: [latest, previous],
    });
    assert.equal(writes.length, 1);
    assertRun(writes[0], "update", latest);
  });
}

test("sweep recovers when the recorded run was deleted", async () => {
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({ check: checkFor(run(1)), runs: [latest] });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("sweep creates a missing check from the PR head", async () => {
  const latest = run(2);
  const writes = await execute({ runs: [latest] });
  assert.equal(writes.length, 1);
  assert.equal(writes[0].head_sha, sha);
  assertRun(writes[0], "create", latest);
});

for (const [state, conclusion] of [
  ["active", "skipped"],
  ["disabled_fork", "action_required"],
]) {
  test(`sweep creates a missing check when the workflow is ${state} and has no run`, async () => {
    const writes = await execute({ workflowState: state });
    assert.equal(writes.length, 1);
    assert.equal(writes[0].method, "create");
    assert.equal(writes[0].head_sha, sha);
    assert.equal(writes[0].conclusion, conclusion);
    assert.equal(JSON.parse(writes[0].output.text).run_id, null);
  });
}

test("sweep picks up a rerun of the same workflow run", async () => {
  const previous = run(1, "push", "failure");
  const latest = run(1, "push", "success", 2);
  const writes = await execute({
    check: checkFor(previous),
    recordedRun: latest,
    runs: [latest],
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("sweep does not rewrite an unchanged check", async () => {
  const latest = run(1);
  assert.deepEqual(
    await execute({
      check: checkFor(latest),
      recordedRun: latest,
      runs: [latest],
    }),
    []
  );
});

for (const conclusion of ["success", "failure", "cancelled"]) {
  test(`recent completed ${conclusion} checks wait for their sweep slice`, async () => {
    const calls = [];
    const previous = run(1, "push", conclusion);
    const writes = await execute({
      check: checkFor(previous),
      runs: [run(2, "workflow_dispatch")],
      slice: [],
      calls,
    });
    assert.deepEqual(writes, []);
    assert.deepEqual(calls, ["checks.listForRef"]);
  });
}

test("the sweep finds a rerun on a recently updated completed PR", async () => {
  const calls = [];
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({
    check: checkFor(run(1)),
    runs: [latest],
    calls,
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
  assert.deepEqual(calls, ["checks.listForRef", "actions.listWorkflowRuns"]);
});

test("the sweep still checks completed runs on older PRs", async () => {
  const oldPr = {
    ...pullRequest,
    updated_at: new Date(now - 24 * 3600 * 1000).toISOString(),
  };
  const latest = run(2, "workflow_dispatch");
  const writes = await execute({
    check: checkFor(run(1)),
    runs: [latest],
    recentPrs: [oldPr],
    slice: [oldPr],
  });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("the sweep paginates across open PR counts beyond 500", async () => {
  const requestedPages = [];
  const totalOpenPrs = 550;
  await execute({
    recentPrs: [],
    slice: [],
    totalOpenPrs,
    requestedPages,
  });
  const slices = Math.ceil(totalOpenPrs / 25);
  const expectedPage = (Math.floor(now / (15 * 60 * 1000)) % slices) + 1;
  assert.deepEqual(requestedPages, [expectedPage]);
});

for (const status of ["queued", "in_progress"]) {
  test(`recent ${status} runs are polled outside the sweep slice`, async () => {
    const previous = { ...run(1), status, conclusion: null };
    const latest = run(1);
    const writes = await execute({
      check: checkFor(previous),
      runs: [latest],
      slice: [],
    });
    assert.equal(writes.length, 1);
    assertRun(writes[0], "update", latest);
  });
}

test("recent checks with no fork run keep looking outside the sweep slice", async () => {
  const missing = checkFor(run(null, "push", "skipped"));
  const latest = run(2);
  const writes = await execute({ check: missing, runs: [latest], slice: [] });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "update", latest);
});

test("recent missing checks are recovered outside the sweep slice", async () => {
  const latest = run(2);
  const writes = await execute({ runs: [latest], slice: [] });
  assert.equal(writes.length, 1);
  assertRun(writes[0], "create", latest);
});

test("a recent active PR in the sweep slice is only polled once", async () => {
  const calls = [];
  const active = { ...run(1), status: "in_progress", conclusion: null };
  await execute({ check: checkFor(active), runs: [active], calls });
  assert.deepEqual(calls, ["checks.listForRef", "actions.listWorkflowRuns"]);
});

const format = (template, ...args) =>
  template.replace(/\{(\d+)\}/g, (_, index) => args[index] ?? "");
const evaluate = (expression, github) =>
  new Function(
    "github",
    "format",
    `return (${expression.replace(/\./g, "?.")});`
  )(github, format);
function concurrencyGroup(github, workflow = ciWorkflow) {
  return workflow.concurrency.group.replace(
    /\$\{\{\s*(.*?)\s*\}\}/g,
    (_, expression) => evaluate(expression, github)
  );
}

const forkPush = {
  event_name: "push",
  repository: "contributor/datafusion-distributed",
  head_ref: "",
  sha: "first",
  ref: "refs/heads/feature",
  workflow: "CI",
};

test("successive pushes to a fork branch cancel the previous run", () => {
  assert.equal(ciWorkflow.concurrency["cancel-in-progress"], true);
  assert.equal(
    concurrencyGroup(forkPush),
    concurrencyGroup({ ...forkPush, sha: "second" })
  );
});

test("different fork branches have separate concurrency groups", () => {
  assert.notEqual(
    concurrencyGroup(forkPush),
    concurrencyGroup({ ...forkPush, ref: "refs/heads/other" })
  );
});

for (const [event_name, ref] of [
  ["push", "refs/heads/main"],
  ["merge_group", "refs/heads/gh-readonly-queue/main/pr-1"],
]) {
  test(`upstream ${ref} runs keep separate groups for each SHA`, () => {
    const upstream = {
      ...forkPush,
      event_name,
      repository: "datafusion-contrib/datafusion-distributed",
      ref,
    };
    assert.notEqual(
      concurrencyGroup(upstream),
      concurrencyGroup({ ...upstream, sha: "second" })
    );
  });
}

test("upstream PR updates share a concurrency group and separate PRs do not collide", () => {
  const upstream = {
    ...forkPush,
    event_name: "pull_request",
    repository: "datafusion-contrib/datafusion-distributed",
    head_ref: "main",
    ref: "refs/pull/1/merge",
  };
  assert.equal(
    concurrencyGroup(upstream),
    concurrencyGroup({ ...upstream, sha: "second" })
  );
  assert.notEqual(
    concurrencyGroup(upstream),
    concurrencyGroup({ ...upstream, ref: "refs/pull/2/merge" })
  );
});

const signalRun = (head_repository, head_branch = "feature") => ({
  workflow: "Fork CI status",
  event_name: "workflow_run",
  event: { workflow_run: { head_repository, head_branch } },
});
const sweepRun = {
  workflow: "Fork CI status",
  event_name: "schedule",
  event: {},
};

test("signal runs for a fork branch share a group and other branches do not", () => {
  const contributor = { full_name: "contributor/datafusion-distributed" };
  const group = (github) => concurrencyGroup(github, forkStatus);
  assert.equal(group(signalRun(contributor)), group(signalRun(contributor)));
  assert.notEqual(
    group(signalRun(contributor)),
    group(signalRun(contributor, "other"))
  );
});

test("a signal run from a deleted fork does not join the group of the sweep", () => {
  const group = (github) => concurrencyGroup(github, forkStatus);
  assert.notEqual(group(signalRun(null)), group(sweepRun));
  assert.equal(
    group(sweepRun),
    group({ ...sweepRun, event_name: "workflow_dispatch" })
  );
});

test("signal runs skip the bridge job unless they come from a fork", () => {
  const runs = (github) => evaluate(forkStatus.jobs.bridge.if, github);
  const signal = (event, head_repository) => ({
    event_name: "workflow_run",
    event: { workflow_run: { event, head_repository } },
  });
  assert.equal(runs(signal("pull_request", { fork: true })), true);
  assert.equal(runs(signal("pull_request", { fork: false })), false);
  assert.equal(runs(signal("pull_request", null)), false);
  assert.equal(runs(signal("push", { fork: true })), false);
});

test("the scheduled and manual sweeps always run the bridge job", () => {
  for (const event_name of ["schedule", "workflow_dispatch"]) {
    const github = { event_name, event: {} };
    assert.equal(evaluate(forkStatus.jobs.bridge.if, github), true);
  }
});

test("pull request signal job runs only for fork pull requests", () => {
  const runs = (fork) =>
    Boolean(
      evaluate(signalWorkflow.jobs.signal.if, {
        event: {
          pull_request: { head: { repo: fork === null ? null : { fork } } },
        },
      })
    );
  assert.equal(runs(true), true);
  assert.equal(runs(false), false);
  assert.equal(runs(null), false);
});

test("ci workflow job conditions match fork PR, upstream branch, main push, and merge queue rules", () => {
  const evalJob = (jobName, github) => {
    const raw = ciWorkflow.jobs[jobName].if;
    const expression = raw.replace(/^\$\{\{\s*(.*?)\s*\}\}$/, "$1");
    return Boolean(evaluate(expression, github));
  };
  const upstreamRepo = "datafusion-contrib/datafusion-distributed";
  const forkRepo = "contributor/datafusion-distributed";
  const cases = [
    [
      "fork PR to main",
      {
        event_name: "pull_request",
        repository: upstreamRepo,
        base_ref: "main",
        event: { pull_request: { head: { repo: { fork: true } } } },
      },
      { heavy: false, lint: true },
    ],
    [
      "fork PR to release branch",
      {
        event_name: "pull_request",
        repository: upstreamRepo,
        base_ref: "branch-53",
        event: { pull_request: { head: { repo: { fork: true } } } },
      },
      { heavy: true, lint: true },
    ],
    [
      "upstream branch PR to main",
      {
        event_name: "pull_request",
        repository: upstreamRepo,
        base_ref: "main",
        event: { pull_request: { head: { repo: { fork: false } } } },
      },
      { heavy: true, lint: true },
    ],
    [
      "upstream push to main",
      {
        event_name: "push",
        repository: upstreamRepo,
        ref: "refs/heads/main",
        event: {},
      },
      { heavy: true, lint: true },
    ],
    [
      "upstream push to feature branch",
      {
        event_name: "push",
        repository: upstreamRepo,
        ref: "refs/heads/feature",
        event: {},
      },
      { heavy: false, lint: false },
    ],
    [
      "fork push to feature branch",
      {
        event_name: "push",
        repository: forkRepo,
        ref: "refs/heads/feature",
        event: {},
      },
      { heavy: true, lint: true },
    ],
    [
      "upstream merge_group",
      {
        event_name: "merge_group",
        repository: upstreamRepo,
        ref: "refs/heads/gh-readonly-queue/main/pr-1",
        event: {},
      },
      { heavy: true, lint: true },
    ],
    [
      "workflow_dispatch",
      {
        event_name: "workflow_dispatch",
        repository: upstreamRepo,
        ref: "refs/heads/main",
        event: {},
      },
      { heavy: true, lint: true },
    ],
  ];
  for (const [label, github, expected] of cases) {
    assert.equal(evalJob("unit-test", github), expected.heavy, label);
    assert.equal(evalJob("format-check", github), expected.lint, label);
    assert.equal(evalJob("typos", github), expected.lint, label);
    assert.equal(evalJob("check-ci-workflows", github), expected.lint, label);
  }
});
