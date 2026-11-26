# rescratch

rescratch 是 Scratch 社区公开作品的镜像，为 XBuilder 的回归测试提供大量真实、版本可追溯的作品。它收录公开作品，持续跟进新作品、作品的修改和互动数据的变化。

**底线：不能影响 Scratch 官方网站的正常服务。** 采集前先测出上游的响应时间基线，采集时响应明显变慢就降速。

- [产品定义](https://github.com/goplus/rescratch/issues/1)：是什么、给谁用、做到什么程度。
- [技术设计](https://github.com/goplus/rescratch/issues/2)：模块接口、采集、存储、对外规范和 CLI，附上游调研结论。
- [实训计划](https://github.com/goplus/rescratch/issues/3)：5 周的交付范围、里程碑和关键节点。
- [M1 · 第 1 周：单机端到端](https://github.com/goplus/rescratch/milestone/1)：先测上游响应时间基线，再让三个模块的最小版本跑通 1,000 个作品。1 万、10 万、100 万个作品只按这 1,000 个样本做成本推算。验收和任务清单见 [#4](https://github.com/goplus/rescratch/issues/4)。

参与开发时，在 #4 里认领任务，按完成条件实现，再向 `main` 提交 PR，附上关联 issue 和验证结果。

## 设计文档

- [接口文档初步设计](docs/接口文档初步设计.md) — API 请求、返回、错误码，以及 Scheduler、Discover 和 data_calc 的交接。
- [模型初步设计](docs/模型初步设计.md) — 按模块查看数据表、字段、约束和多机调度规则。
