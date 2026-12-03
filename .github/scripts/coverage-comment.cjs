const marker = '<!-- rescratch-go-coverage -->';

function summary(patch) {
  if (!patch || patch.coverage == null) return '本次改动覆盖率暂不可用。';
  const { hits, misses, partials } = patch;
  if (hits + misses + partials === 0) return '本次没有可统计的改动行。';
  if (misses + partials === 0) return '本次改动已全部覆盖。';

  const details = [];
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

  // Uploads are processed asynchronously. Never use totals from an older PR head.
  let patch, coverage;
  for (let attempt = 0; attempt < 6; attempt++) {
    if (attempt) await new Promise(resolve => setTimeout(resolve, 10000));
    const comparison = await report(`/compare/?pullid=${number}&has_diff=true`);
    if (comparison?.head_commit === sha) {
      coverage = comparison.totals?.head?.coverage;
      if (comparison.totals?.base?.coverage != null) patch = comparison.totals.patch;
      if (patch && coverage != null) break;
    }
  }
  if (coverage == null) coverage = (await report(`/commits/${sha}/`))?.totals?.coverage;

  const issue = { owner, repo, issue_number: number };
  const comments = await github.paginate(github.rest.issues.listComments, issue);
  const existing = comments.find(c => c.user.login === 'github-actions[bot]' && c.body.startsWith(marker));
  const { data: pr } = await github.rest.pulls.get({ owner, repo, pull_number: number });
  if (pr.state !== 'open' || pr.head.sha !== sha) return core.info('跳过已更新或关闭的 PR。');

  const overall = coverage == null ? '整体覆盖率暂不可用' : `整体覆盖率 **${Number(coverage).toFixed(2)}%**`;
  const body = `${marker}\n**Go 测试覆盖率**\n\n${summary(patch)}  \n${overall} · [查看报告](https://app.codecov.io/gh/${owner}/${repo}/pull/${number})`;
  if (existing) {
    await github.rest.issues.updateComment({ owner, repo, comment_id: existing.id, body });
  } else {
    await github.rest.issues.createComment({ ...issue, body });
  }
};
