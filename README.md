# rescratch

rescratch 的目标是为 XBuilder 的回归测试提供可追溯的 Scratch 公开作品。镜像按作品和版本保存观察到的项目文件及其引用的资源，让测试者可以取回同一份输入，经 `sb2xbp` 转换后复现测试结果。

- [产品提案](https://github.com/goplus/rescratch/issues/1) 说明使用场景、版本规则和采集边界。产品范围的讨论集中在这条 issue。
- [技术调研](https://github.com/goplus/rescratch/labels/research) 记录 Scratch API 的实测结果、项目文件格式和内容版本的判定依据。
- [M1 · 10,000 个公开作品的采集验证](https://github.com/goplus/rescratch/milestone/1) 列出可认领的开发任务及验收条件。先用其中 1,000 个作品核对流程，再在同一份万级清单上跑两轮，比较数据完整性和采集成本。

## 一期设计

- [M1模型设计](docs/模型初步设计.md)：固定 1,000 项目轮询、Kodo 内容寻址、版本管理和一期数据库表。
- [M1接口文档设计](docs/接口文档初步设计.md)：M1 的版本查询、原始文件、导出和采集运行报告接口。

参与开发时，可以在 M1 中认领一条 issue，按其中的完成条件实现，再向 `main` 提交 PR，附上关联 issue 和验证结果。
