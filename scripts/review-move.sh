#!/bin/sh
# 验证本次改动是否为纯搬运，不改变行为。
# 用法：scripts/review-move.sh [远端/分支，优先 upstream/main，其次 origin/main]
#
# 基线必须指向远端已合入的主线。用本地 main 会在 fork 工作流下把
# 别人已合入的提交算进来，产生假警报。
set -e
if [ -n "$1" ]; then
  base="$1"
elif git remote get-url upstream >/dev/null 2>&1; then
  base=upstream/main
elif git remote get-url origin >/dev/null 2>&1; then
  base=origin/main
else
  echo "无法确定基线：请配置 upstream 远端指向 goplus/rescratch，或显式传入基线" >&2
  exit 1
fi
echo "=== 基线: $base ==="
remote=${base%%/*}
branch=${base#*/}
if [ "$remote" = "$base" ] || ! git check-ref-format "refs/heads/$branch"; then
  echo "无效基线：请使用 远端/分支 格式" >&2
  exit 1
fi
ref="refs/remotes/$base"
git fetch --quiet -- "$remote" "+refs/heads/$branch:$ref"
base_commit=$(git rev-parse --verify "$ref^{commit}")

echo "=== 改动的测试文件是否只改了 import ==="
# 保留完整上下文，区分 import 块中的路径与测试正文里的同名字符串。
test_diff=$(git diff -M30% --diff-filter=MR -U2147483647 "$base_commit"... -- '*_test.go')
test_changes=$(printf '%s\n' "$test_diff" | awk '
  /^diff --git / { hunk = oldImport = newImport = 0 }
  /^@@ / { hunk = 1; next }
  hunk && /^[ +\-]/ {
    side = substr($0, 1, 1)
    line = substr($0, 2)
    inImport = (side == "-" ? oldImport : newImport)
    if (side != " " && !((inImport || line ~ /^import[[:space:]]/) &&
        line ~ /^[[:space:]]*(import[[:space:]]+)?(([[:alnum:]_]+|\.)[[:space:]]+)?"github\.com\/goplus\/rescratch\/[^"]+"[[:space:]]*$/)) print
    if (line ~ /^import[[:space:]]*\(/ || line ~ /^[[:space:]]*\)/) {
      opens = (line ~ /^import/)
      if (side != "+") oldImport = opens
      if (side != "-") newImport = opens
    }
  }')
if [ -n "$test_changes" ]; then
  printf '%s\n' "$test_changes"
  exit 1
fi
echo "✓ 无断言改动"

echo "=== 是否存在非 rename 的重写 ==="
changes=$(git diff -M30% --name-status --diff-filter=ar "$base_commit"...)
if [ -n "$changes" ]; then
  printf '%s\n' "$changes"
else
  echo "✓ 全为 rename 或新增"
fi

echo "=== 护栏 ==="
if go test ./... >/dev/null 2>&1 && go vet ./... >/dev/null 2>&1; then
  echo "✅ 全绿"
else
  echo "❌ 护栏未通过，请单独运行 go test ./... 与 go vet ./... 查看原因"
  exit 1
fi

# 未设置 TEST_DATABASE_URL 时数据库用例会静默跳过，此时护栏不覆盖 SQL 路径。
if go test ./internal/integration/executorarchive/ -v 2>&1 | grep -q '^--- SKIP'; then
  echo "⚠️  集成测试被跳过（未设置 TEST_DATABASE_URL），本次护栏未覆盖数据库路径"
fi

if [ -n "$changes" ]; then
  echo "存在重命名和新增以外的改动，请检查上方文件列表" >&2
  exit 1
fi
