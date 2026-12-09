module.exports = async ({ github, context, base }) => {
  const run = context.payload.workflow_run;
  if (!run.head_repository) {
    return [];
  }
  const { data } = await github.rest.pulls.list({
    owner: context.repo.owner,
    repo: context.repo.repo,
    state: "open",
    head: `${run.head_repository.owner.login}:${run.head_branch}`,
    ...(base && { base }),
  });
  return data;
};
