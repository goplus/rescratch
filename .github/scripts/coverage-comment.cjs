const marker = '<!-- rescratch-go-coverage -->';

function hasPatchLines(patch) {
  return patch != null && patch.coverage != null && patch.hits + patch.misses + patch.partials > 0;
}

function summary(patch, changedGo) {
  if (!changedGo) return '本次未改动 Go 代码。';
  if (!hasPatchLines(patch)) return '本次改动覆盖率暂不可用。';
  const target = Number.parseFloat(process.env.PATCH_COVERAGE_TARGET);
  if (!Number.isFinite(target)) throw new Error('Codecov 增量覆盖率目标必须是数值。');
  const verdict = Number(patch.coverage) >= target ? '已达到' : '未达到';
  const { misses, partials } = patch;
  const details = [`${verdict} ${target}%`];
  if (misses) details.push(`${misses} 行未覆盖`);
  if (partials) details.push(`${partials} 行部分覆盖`);
  return `本次改动覆盖 **${patch.coverage}%**，${details.join('，')}。`;
}

module.exports = async function ({ github, context, core }) {
  const { owner, repo } = context.repo;
  const number = Number(process.env.PR_NUMBER);
  const sha = context.payload.workflow_run.head_sha;
  const token = process.env.CODECOV_API_TOKEN;
  if (!token) throw new Error('请配置能读取本仓库报告的 CODECOV_API_TOKEN。');

  const api = `https://api.codecov.io/api/v2/github/${owner}/repos/${repo}`;
  async function report(path) {
    const response = await fetch(api + path, {
      headers: { Authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(20000),
    });
    if (response.status === 404) return null;
    if (!response.ok) throw new Error(`Codecov API 返回 HTTP ${response.status}`);
    return response.json();
  }

  const pull = { owner, repo, pull_number: number };
  const files = await github.paginate(github.rest.pulls.listFiles, { ...pull, per_page: 100 });
  const { data: current } = await github.rest.pulls.get(pull);
  if (current.state !== 'open' || current.head.sha !== sha) return core.info('跳过已更新或关闭的 PR。');
  // The GitHub API can truncate large diffs. Only claim no Go changes for a complete list.
  const changedGo = files.length < current.changed_files ||
    files.some(f => f.filename.endsWith('.go') || f.previous_filename?.endsWith('.go'));

  // Uploads are processed asynchronously. Never use totals from an older PR head.
  let patch, coverage;
  for (let attempt = 0; attempt < 6; attempt++) {
    if (attempt) await new Promise(resolve => setTimeout(resolve, 10000));
    const comparison = await report(`/compare/?pullid=${number}&has_diff=true`);
    if (comparison?.head_commit === sha) {
      coverage = comparison.totals?.head?.coverage;
      if (comparison.totals?.base?.coverage != null) patch = comparison.totals.patch;
      if (coverage != null && (!changedGo || hasPatchLines(patch))) break;
    }
  }
  if (coverage == null) coverage = (await report(`/commits/${sha}/`))?.totals?.coverage;

  if (hasPatchLines(patch)) {
    core.info(`Codecov ${sha}: patch=${patch.coverage}% hits=${patch.hits} misses=${patch.misses} partials=${patch.partials}`);
  }

  const issue = { owner, repo, issue_number: number };
  const comments = await github.paginate(github.rest.issues.listComments, issue);
  const existing = comments.find(c => c.user.login === 'github-actions[bot]' && c.body.startsWith(marker));
  const { data: pr } = await github.rest.pulls.get(pull);
  if (pr.state !== 'open' || pr.head.sha !== sha) return core.info('跳过已更新或关闭的 PR。');

  const overall = coverage == null ? '整体覆盖率暂不可用' : `整体覆盖率 **${Number(coverage).toFixed(2)}%**`;
  const body = `${marker}\n**Go 测试覆盖率**\n\n${summary(patch, changedGo)}  \n${overall} · [查看报告](https://app.codecov.io/gh/${owner}/${repo}/pull/${number})`;
  if (existing) {
    await github.rest.issues.updateComment({ owner, repo, comment_id: existing.id, body });
  } else {
    await github.rest.issues.createComment({ ...issue, body });
  }
};
