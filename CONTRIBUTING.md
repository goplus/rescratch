# rescratch 团队协作指南

从 M1 任务清单认领一项工作，向 `goplus/rescratch` 的 `main` 提交 PR。分支、提交和检查命令沿用仓库现行约定。本稿中的接口交接和评审分工供团队确认。[M1 任务清单](https://github.com/goplus/rescratch/issues/4) · [开发说明](docs/开发说明.md)

## 认领任务

- 先查已有 Issue。任务已有负责人时，先在原帖商量分工。需要拆子任务时，把子 Issue 链回对应的 M1 验收项。
- 认领时写清负责人、完成条件和需要谁提供什么。报告 Bug 时，附最短复现步骤、预期结果和实际结果。
- 例如，“我接作品列表和详情。需要 API 同学提供列表和详情的响应样例。第一版能按 ID 搜到作品、点开详情，并分别展示搜索无结果和请求失败。” 后端接口的交付进度见 [#20](https://github.com/goplus/rescratch/issues/20)。

## 跨模块交接

| 交接双方 | 提供给对方什么 |
| --- | --- |
| Sync → Git Server | Sync 使用 Catalog 返回的仓库 ID，通过 Storage 上传对象，再用固定发布编号向 Catalog 提交作品成果。Git Server 一次提交快照、作品记录和回执，Sync 凭回执结算采集任务。 |
| Git Server、Sync → Web API | Catalog 提供作品、历史和对应的固定提交。Storage 按该提交读文件。采集运行和请求统计由 Sync 提供。接入进度见 [#53](https://github.com/goplus/rescratch/issues/53)。 |
| Web API → Web 前端、CLI | API 负责人给出请求、响应和典型错误样例，注明哪些接口已可联调。客户端负责人用同一份样例验证页面或命令，再用同一操作接真实服务。 |

变更字段含义、错误码或导出格式时，提出方在 Issue 或 PR 里贴一组变更前后的输入和结果，请受影响的调用方确认。接口提供方把结论写回对应规范，同步更新脱敏样例。

例如，一个作品缺少声音文件时，API 和 CLI 用同一个作品核对默认导出的 `409 VERSION_INCOMPLETE`，再核对显式允许缺件时 ZIP 里的缺件清单。[架构与分工 #16](https://github.com/goplus/rescratch/issues/16) · [M1 接口规范](docs/M1接口文档设计.md)

## 分支、提交与 PR

1. 从最新的 `upstream/main` 建功能分支，推到个人 fork，PR 的目标选 `goplus/rescratch:main`。已有 PR 的修订继续推到原分支。
2. 一个 PR 交付一项能单独验收的改动。提交消息遵循 Conventional Commits，并使用 `git commit -s` 添加 sign-off。例如 `git commit -s -m "feat(web): 支持按作品 ID 查看详情"`。
3. 按 PR 模板填写“关联 issue”和“验证方式”。第一栏写这次完成哪一项，第二栏写操作、预期和实际结果。例如，只完成 #20 的列表和详情时写 `Refs #20`。满足该 Issue 的全部完成条件时写 `Closes #20`。[PR 模板](.github/pull_request_template.md)

## 验证、评审与合并

| 改动 | 交审时附什么 |
| --- | --- |
| Go 代码 | 用 `gofmt` 格式化改动文件，运行 `git diff --check`。在仓库根目录执行与 CI 相同的 `go test ./...` 和 `go vet ./...`。[Go CI](.github/workflows/ci.yml) |
| 页面或 CLI 行为 | 附上页面操作或命令，以及实际显示、退出状态或下载结果。注明用固定样例测试、已接入真实 API，或已完成真实归档联调。 |
| 仅文档 | 检查 Markdown、链接和示例与现行规范是否一致，运行 `git diff --check`。 |

建议每个 PR 邀请一位熟悉改动的非作者评审。涉及跨模块接口时，请实际调用方核对样例。评审意见指出哪一步会出问题、影响谁，作者在原讨论中回复修改位置或保留做法的理由。

相关检查通过、阻塞意见处理后，由有合并权限的维护者合并。负责人在任务 Issue 勾选已完成项，附上 PR 和验证结果。仍在等真实服务或下游验证时，写清剩下哪一步、由谁接手。
