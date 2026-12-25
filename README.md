# rescratch

rescratch 是 Scratch 社区公开作品的镜像，为 XBuilder 的回归测试提供大量真实、版本可追溯的作品。它收录公开作品，持续跟进新作品、作品的修改和互动数据的变化。

本地浏览归档作品，见[作品查询页的启动和联调步骤](docs/开发说明.md#启动作品查询页)。终端支持用 `rescratch log` 查看历史、用 `rescratch cat` 读取源码、用 `rescratch export` 导出指定版本的 ZIP。[CLI 安装与使用](docs/开发说明.md#在终端查看作品历史)

发现侧把观察目标转换为任务交给 Scheduler Core。Core 将任务派发给 Executor，Executor 采集后向 Archive 发布并回报结果，Web 用只读账号查询作品并从 Archive 下载文件。[启动 Executor 与调度任务](docs/api/executor.md) · [Archive 对外接入指南和示例](docs/api/archive-integration.md) · [普通仓库命令](docs/api/archive.md#在终端操作普通仓库)

发现侧首扫、元数据复访、不可访问复扫、归档、主评论、素材修复与故障恢复提供独立的[本地联调入口](docs/开发说明.md#发现侧本地验证)，使用 PostgreSQL 保存进度并向真实 Scheduler Core 提交任务。Scheduler Core 已有常驻派发入口，Executor 已接入四类任务、Archive 保存、心跳、报告和恢复。Discovery 进程的结果客户端正式配置以及真实 Scratch/Archive 联调仍待完成。

**底线：不能影响 Scratch 官方网站的正常服务。** 采集前先测出上游的响应时间基线，采集时响应明显变慢就降速。

- [产品定义](https://github.com/goplus/rescratch/issues/1)：是什么、给谁用、做到什么程度。
- [技术设计](https://github.com/goplus/rescratch/issues/2)：模块接口、采集、存储、对外规范和 CLI，附上游调研结论。
- [实训计划](https://github.com/goplus/rescratch/issues/3)：5 周的交付范围、里程碑和关键节点。
- [M1 · 第 1 周：单机端到端](https://github.com/goplus/rescratch/milestone/1)：先测上游响应时间基线，再让三个模块的最小版本跑通 1,000 个作品。1 万、10 万、100 万个作品只按这 1,000 个样本做成本推算。验收和任务清单见 [#4](https://github.com/goplus/rescratch/issues/4)。

## 一期设计

- [已实现 API 文档](docs/api/README.md)：查看项目、版本历史、文件读取、ZIP、采集运行管理和健康检查的调用说明及 Storage 对接边界。
- [M1 模型设计](docs/M1模型设计.md)：固定 1,000 项目轮询、Kodo 内容寻址、版本管理和一期数据库表。
- [M1 接口文档设计](docs/M1接口文档设计.md)：M1 的版本查询、原始文件、导出和采集运行报告接口。
- [M1 Sync 与 Storage Spec](docs/M1%20Sync%20与%20Storage%20Spec.md) 定义采集交接、快照提交和故障恢复。
- [开发说明](docs/开发说明.md) 包含本地 PostgreSQL、Go 模型、[Web Server 启动](docs/开发说明.md#9-web-server-第一阶段)、[第二阶段历史与文件读取](docs/开发说明.md#10-web-server-第二阶段)、[第三阶段导出与管理查询](docs/开发说明.md#11-web-server-第三阶段)及验证命令。

选择 Issue 类型、认领和交接任务、更新状态或提审 Proposal 和 PR 时，见[团队协作指南](CONTRIBUTING.md)。[新建 Issue](https://github.com/goplus/rescratch/issues/new/choose) · [仓库 Issue 视图](https://github.com/goplus/rescratch/issues/views)
