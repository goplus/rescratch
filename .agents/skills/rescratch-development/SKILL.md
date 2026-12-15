---
name: rescratch-development
description: 开发或审查 rescratch 的 Go 模型、同步逻辑、HTTP 接口、数据库配置和项目文档时使用。
---

# rescratch 项目开发

- 改归档或采集的持久化类型时，对照 [M1 模型设计](../../../docs/M1模型设计.md) 核对适配层 SQL 的列名、Scan 字段顺序、可空性和关联键。
- 改同步逻辑时，已发布版本的源码复用、任务计数和素材补偿沿用 [架构讨论 #14](https://github.com/goplus/rescratch/issues/14) 中已确认的约定。
- 改 HTTP 接口时，对照 [M1 接口文档设计](../../../docs/M1接口文档设计.md) 检查请求、响应和错误码，并同步 [已实现 API 文档](../../../docs/api/README.md) 的入口、参数、示例与错误码；设计中未实现的路由不写入实现清单。
- 改 `config/` 或 `compose.yaml` 时，按 [PostgreSQL 配置说明](../../../docs/开发说明.md#8-postgresql-yaml-配置) 核对默认值、配置示例和启动方式。

- 检查进程边界时运行 `go list -deps ./cmd/rescratch-web ./internal/web/...`，确认 Web 未依赖 `internal/archive`。归档协议示例使用 PostgreSQL 测试库运行 `go test -run Example ./internal/archive/http/`。

修改归档、采集或 Web 的包结构时，运行 `go test ./internal/archive -run "TestArchiveImports|TestPackageLayout"`。核对[模块目录和五个启动入口](../../../docs/开发说明.md#2-目录与文档)。

文档放置位置、验证命令和提交约定见 [开发说明](../../../docs/开发说明.md)。
