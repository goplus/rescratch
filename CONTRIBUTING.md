# rescratch 团队协作指南

在 Issue 中认领工作、讨论方案、记录验收结果。代码和文档通过 PR 合入 `goplus/rescratch` 的 `main`。一期交付范围见 [M1 任务清单](https://github.com/goplus/rescratch/issues/4)，本地运行与检查命令见[开发说明](docs/开发说明.md)。

## 建单与认领

产品仓的 Issue 跟踪与代码变更直接相关的决策、缺陷和任务。零散需求先在需求池收敛，客户配置和线上操作走运维工单。建单前先查已有 Issue，有人正在做同一件事时在原帖商量分工。[新建 Issue](https://github.com/goplus/rescratch/issues/new/choose)

| Issue 类型与模板 | 什么时候选 |
| --- | --- |
| [UED-Design 产品与体验设计](.github/ISSUE_TEMPLATE/ued-design.yml) | 决定产品给谁用、用户怎么操作、能看到什么结果。例子见[公开作品镜像的产品定义 #1](https://github.com/goplus/rescratch/issues/1)。 |
| [SysArch-Design 系统架构设计](.github/ISSUE_TEMPLATE/sysarch-design.yml) | 决定多个模块如何分工、通过什么协议交接、各自可以依赖哪些约定。例子见[Sync 与 Git Server 分层 #16](https://github.com/goplus/rescratch/issues/16)。 |
| [Feat-Design 功能设计](.github/ISSUE_TEMPLATE/feat-design.yml) | 决定一项模块功能的输入、处理流程、输出和异常行为。例子见[查看历史和读取原文件 #25](https://github.com/goplus/rescratch/issues/25)。 |
| [Bug 缺陷](.github/ISSUE_TEMPLATE/bug.yml) | 已有功能偏离约定，需要修复。例如，指定了旧版本，下载到的却是当前版本。 |
| [Task 事务性任务](.github/ISSUE_TEMPLATE/task.yml) | 行为已定，执行与代码直接相关的事务性工作，例如给已有的版本排序规则补单元测试。 |

五种模板都会填写对应的 `Type`。前三种是 Proposal，需要评审。新功能先在设计 Issue 中确定行为并通过评审，已有决议的功能可以直接在实施 PR 中引用原 Issue。复杂需求先确定产品边界，再按需拆出架构或模块功能提案，各自在正文链接上层决议。Bug 和 Task 可直接认领、修复或执行，按各自的验收条件关单。

尚未排期、也未开工的事项，建单时将 `Assignees` 留空。排期后指定一位主负责人，执行人还没定就由发起人先认领。交接时换成接手人，在评论里写清已完成什么、下一步要做什么。

需要分别排期、交接或验收的工作，用 `Sub-issues` 挂到父 Issue。M1 的子任务写清对应哪项验收。首个子任务开工时，由父任务负责人将父单转为 `In progress`，各子项和整体验收完成后再关父单。一个任务分几次提交代码，可以用多个 PR 引用同一条 Issue。团队负责人用 `Milestone` 安排当前迭代，`Priority` 可按需补充。

## Issue 状态与看板

负责人在 Issue 标题旁更新 `Status`。要保存「团队任务」共享看板，在仓库 Issue 视图中选 `New view`，可见范围选 `Shared`，查询填 `is:issue -status:"Not planned" -status:Duplicate`。在 `View options` 里选 `Board`，按 `Status` 分列。这样 `Done` 列只统计已完成事项。[仓库 Issue 视图](https://github.com/goplus/rescratch/issues/views)

| 状态 | 什么时候进入 |
| --- | --- |
| `Backlog` | 与代码相关、尚未排期的事项，也包括已通过、等待开发轮次的提案。 |
| `Todo` | 已计划，有主负责人和可检查的完成条件，等待开工。尚未关联 PR 的 `Backlog` 事项指派给成员后会自动进入 `Todo`。 |
| `In progress` | 开始写方案、开发、排查或联调。等待外部依赖时，写明等谁提供什么、由谁继续跟进。 |
| `In review` | 方案已提交给评审人，或交付该 Issue 的最终 PR 已准备好评审。 |
| `Done` | 该 Issue 的验收条件已全部满足。负责人回填结果后关闭为已完成。可直接验收的任务从 `In progress` 进入 `Done`。 |

合入就能完成整项验收的 PR，可以写 `Closes #编号` 或在 Issue 的 `Development` 栏关联。GitHub 可随关联 PR 从 Draft 转为 Ready for review 更新 Issue 状态，合入 `main` 时还可自动关单。阶段性 PR 只在正文写 `Refs #编号`，Issue 由负责人继续跟到验收。[GitHub 的关联与关单规则](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue)

## 提出和评审 Proposal

标题写清要决定的事项。创建 Issue 后，在右侧 `Fields` 将 `Proposal` 设为 `Draft`。作者开始写方案时，将 `Status` 设为 `In progress`。如果还没有负责人，先认领再更新进度。正文篇幅按需，提审前用下面四项核对内容。

1. 谁遇到了什么问题，本次目标与非目标是什么。
2. 新增的用户行为、接口契约或模块规则是什么。同一项约定在一处定义，沿用的约定链接到已有决议。
3. 为什么这样取舍。用一个反例说明边界，以及必须保留的已有行为。
4. 哪些正常和异常路径须有单元测试，用什么输入、操作和可观察的结果验收。

提审时在 Issue 评论里用 `@用户名` 邀请评审人，写清要确认的问题，将 `Status` 设为 `In review`。产品或业务负责人评审 `UED-Design`，架构负责人会同受影响模块评审 `SysArch-Design`，熟悉模块的同事评审 `Feat-Design`。原则上请作者以外的人作出评审结论。

| 评审结果 | 如何记录 |
| --- | --- |
| 需要修改 | 评审人说明要调整什么。作者保留 `Proposal = Draft`，将 `Status` 转回 `In progress`，修订正文后再提审。 |
| 通过 | 评审方确认关键设计、边界和验收要求齐备，在 Issue 留下通过记录，将 `Proposal` 设为 `Accepted` 并加绿色 `Resolution` 标签。开发尚未排期时，负责人将 `Status` 从 `In review` 改回 `Backlog`。排入目标 `Milestone` 后按实际进度更新。 |
| 拒绝 | 评审方说明理由，将 `Proposal` 设为 `Rejected`，以 `Not planned` 关闭。 |

`Resolution` 只用于已接受的决议。提案正文、评审意见和历史决议保存在 GitHub Issues。以后若改变已通过的行为，另开一条 `Draft` Proposal，链接原决议并写明拟替代的约定。原 Issue 保留当时通过的内容。

## 排查 Bug

报告时写明复现环境、操作步骤、预期与实际结果。作品相关问题可附作品 ID、版本或所用样例，偶发问题写明已知触发条件。排查人在评论里记录每轮证据和下一步，确认根因和修复办法后更新正文。

修复方案在 Bug 里讨论。如果需要改变原先约定的行为，另开设计 Issue 并链接该 Bug。在包含修复的版本上，用原来的数据和操作步骤复测，把修复版本和实际结果补回 Bug 正文。

合入前已复测通过并回填结果，且合入即可完成整项验收时，PR 可写 `Closes #编号`。需要合入后复测时，PR 正文只写 `Refs #编号`，由负责人复测通过并回填结果后关单。

## 跨模块交接

交接双方在任务 Issue 中确认谁提供接口或样例、谁负责联调，以及何时可以开始验证。

| 交接双方 | 提供给对方什么 |
| --- | --- |
| Sync → Git Server | Sync 使用 Catalog 返回的仓库 ID，通过 Storage 上传对象，再用固定发布编号向 Catalog 提交作品成果。Git Server 一次提交快照、作品记录和回执，Sync 凭回执结算采集任务。 |
| Git Server、Sync → Web API | Catalog 提供作品、历史和对应的固定提交。Storage 按该提交读文件。采集运行和请求统计由 Sync 提供。接入进度见 [#53](https://github.com/goplus/rescratch/issues/53)。 |
| Web API → Web 前端、CLI | API 负责人给出请求、响应和典型错误样例，注明哪些接口已可联调。客户端负责人用同一份样例验证页面或命令，再用同一操作接真实服务。 |

变更字段含义、错误码或导出格式时，提出方在设计 Issue 中贴一组变更前后的输入和结果，请受影响的调用方确认。实现时由接口提供方在同一个 PR 更新面向使用者的调用说明和脱敏样例。

例如，一个作品缺少声音文件时，API 和 CLI 用同一个作品核对默认导出的 `409 VERSION_INCOMPLETE`，再核对显式允许缺件时 ZIP 里的缺件清单。[版本导出使用说明](docs/api/web/export.md)

## 分支、提交与 PR

1. 从最新的 `upstream/main` 建功能分支，推到个人 fork，PR 的目标选 `goplus/rescratch:main`。已有 PR 的修订继续推到原分支。
2. 一个 PR 交付一项能单独验收的改动。提交消息遵循 Conventional Commits，并使用 `git commit -s` 添加 sign-off。例如 `git commit -s -m "feat(web): 支持按作品 ID 查看详情"`。
3. 每个 PR 都要在正文关联对应的已通过提案、Bug 或 Task，写明交付的验收项和验证结果。合入 `main` 即满足全部验收条件时写 `Closes #编号`。分阶段交付、合入后还要联调或等下游验证时写 `Refs #编号`。[PR 模板](.github/pull_request_template.md)

例如，CLI 的同一个 PR 用 `Closes #25` 关联历史查询和原文件读取，用 `Refs #26` 记录 ZIP 导出的进展。后者还要用 Scratch 3、2、1.4 三种作品验证 XBuilder 转换，由 #26 的负责人收齐结果后关单。[CLI PR #51](https://github.com/goplus/rescratch/pull/51) · [下游验收 #26](https://github.com/goplus/rescratch/issues/26)

## 验证、评审与合并

| 改动 | 交审时附什么 |
| --- | --- |
| Go 代码 | 用 `gofmt` 格式化改动文件，运行 `git diff --check`。在仓库根目录执行与 CI 相同的 `go test ./...` 和 `go vet ./...`。[Go CI](.github/workflows/ci.yml) |
| 页面或 CLI 行为 | 附上页面操作或命令，以及实际显示、退出状态或下载结果。注明用固定样例测试、已接入真实 API，或已完成真实归档联调。 |
| 仅文档 | 检查 Markdown、链接和示例与现行规范是否一致，运行 `git diff --check`。 |

PR 创建后，仓库会自动把作者设为该 PR 的 Assignee。准备好交审时，将 Draft PR 转为 Ready for review，在 `Reviewers` 邀请熟悉改动的非作者做人工评审。涉及跨模块接口时，请实际调用方核对样例。评审意见写清哪一步会出问题、影响谁。对人工评审和 `fennoai[bot]` 等评审机器人提出的问题，作者在原讨论中逐条回复修改位置或说明保留原做法的理由。

人工评审人核对处理结果后决定是否批准。必需的 CI 通过并取得人工批准后，由有合并权限的维护者合并。负责人在任务 Issue 勾选已完成项，附上 PR 和验证结果。仍在等真实服务或下游验证时，写清剩下哪一步、由谁接手。
