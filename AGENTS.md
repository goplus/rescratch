# rescratch 开发入口

主仓库为 `goplus/rescratch`，主分支为 `main`。

认领任务、交接接口或提交 PR 前，先阅读并遵循[团队协作指南](CONTRIBUTING.md)。

开发或审查本项目的代码和文档时，使用 [rescratch-development](.agents/skills/rescratch-development/SKILL.md)。

修改服务入口时分别检查 `cmd/rescratch-archive` 和 `cmd/rescratch-web`。Web 只读数据库，通过 archive 私有 HTTP 读取对象。涉及归档接入的变更须同步[接入指南](docs/api/archive-integration.md)及可执行示例。
