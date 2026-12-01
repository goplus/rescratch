# rescratch 开发入口

- 主仓库为 `goplus/rescratch`，主分支为 `main`。
- 开发约定和模型实现说明统一见 [docs/开发说明.md](docs/开发说明.md)。处理仓库内开发任务时先读取相关章节。
- 模型契约见 [M1 模型设计](docs/M1模型设计.md)，HTTP 契约见 [M1 接口文档设计](docs/M1接口文档设计.md)。实际需求以本次用户指令、当前代码和已确认设计为依据。
- 正式说明文件放入 `docs/`，源码目录保留代码和必要注释，根目录 README 维护导航。

## 仓库技能

在本仓库编写或审查 Go 模型、模块接口、正式文档及开发流程时，使用 [rescratch-development](.agents/skills/rescratch-development/SKILL.md)。单纯撰写日报或一般概念解释无需加载该技能。

遵守用户在当前会话中的开发与提交范围；用户要求先 review 时，完成本地修改及必要验证后交付审阅。
