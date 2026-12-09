# Index

Welcome to the DataFusion Distributed contributor guide!

- [Setup](02-setup.md) - Getting started with development
- [Tests](03-tests.md) - Writing and running unit and integration tests
- [Benchmarks](04-benchmarks.md) - Running, qualifying, and writing benchmarks
- [Code review](05-code-review.md) - Reviewing changes for correctness

## Pull Requests from Forks

A pull request from a fork to `main` runs the full CI workflow on your fork,
using your own GitHub Actions runners. The main repository runs only the fast
lint and workflow validation jobs (`format-check`, `typos`, and
`check-ci-workflows`) on the pull request and mirrors your fork's run as a
`CI (fork)` check. The `CI (fork)` check is informational; upstream runs the
full CI workflow on the merge queue or when commits land on `main`. Pull
requests from branches in the main repository and fork pull requests targeting
branches other than `main` run the full CI workflow upstream.

To make fork CI work:

1. Before you push your branch, open the **Actions** tab on your fork and
   confirm the prompt to enable workflows.
2. Keep the `main` branch of your fork in sync with upstream. Runs on your
   branches restore the Rust build caches saved by runs on your `main` branch,
   so a synced fork builds much faster.
3. Rebase your branch on `main` before you push. The fork run tests your branch
   head, while upstream tests the merged result.

Pushes that change only files under `docs/` or Markdown (`*.md`) files do not
start the CI workflow on your fork.

## Documentation

Write documentation as a description of the current project. Avoid explaining
commands or features by comparing them with a previous implementation or using
phrases such as "as before" or "formerly." Put historical context and migration
instructions in the applicable upgrade guide instead.
