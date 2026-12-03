# rescratch

rescratch 是 Scratch 社区公开作品的镜像，为 XBuilder 的回归测试提供大量真实、版本可追溯的作品。它收录公开作品，持续跟进新作品、作品的修改和互动数据的变化。

本地浏览归档作品，见[作品查询页的启动和联调步骤](docs/开发说明.md#启动作品查询页)。

**底线：不能影响 Scratch 官方网站的正常服务。** 采集前先测出上游的响应时间基线，采集时响应明显变慢就降速。

- [产品定义](https://github.com/goplus/rescratch/issues/1)：是什么、给谁用、做到什么程度。
- [技术设计](https://github.com/goplus/rescratch/issues/2)：模块接口、采集、存储、对外规范和 CLI，附上游调研结论。
- [实训计划](https://github.com/goplus/rescratch/issues/3)：5 周的交付范围、里程碑和关键节点。
- [M1 · 第 1 周：单机端到端](https://github.com/goplus/rescratch/milestone/1)：先测上游响应时间基线，再让三个模块的最小版本跑通 1,000 个作品。1 万、10 万、100 万个作品只按这 1,000 个样本做成本推算。验收和任务清单见 [#4](https://github.com/goplus/rescratch/issues/4)。

M1 单机采集使用[固定的 1,000 个作品 ID](config/m1-project-ids.txt)。年代分布、40 个难例和校验方法见[样本说明](samples/README.md)。

## 一期设计

- [已实现 API 文档](docs/api/README.md)：按模块查看项目列表、详情及健康检查的调用说明。
- [M1 模型设计](docs/M1模型设计.md)：固定 1,000 项目轮询、Kodo 内容寻址、版本管理和一期数据库表。
- [M1 接口文档设计](docs/M1接口文档设计.md)：M1 的版本查询、原始文件、导出和采集运行报告接口。
- [M1 Sync 与 Storage Spec](docs/M1%20Sync%20与%20Storage%20Spec.md) 定义采集交接、快照提交和故障恢复。
- [开发说明](docs/开发说明.md) 包含本地 PostgreSQL、Go 模型、[Web Server 启动与第一阶段查询](docs/开发说明.md#9-web-server-第一阶段)及验证命令。

任务认领、接口交接和 PR 评审见[团队协作指南](CONTRIBUTING.md)。
