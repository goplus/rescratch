# rescratch API 文档

本目录记录已实现接口，按模块维护实体、参数、响应示例、错误码和行为限制。组织方式参考 LAS 的 `docs/api/`，协议使用 rescratch 自身约定。

## 文档入口

| 模块 | 文档 | 当前范围 |
| --- | --- | --- |
| Web Server | [项目查询](web/projects.md) | 项目列表、项目详情 |
| Web Server | [健康检查](web/health.md) | 存活检查、查询依赖就绪检查 |

这四个接口由 [PR #23](https://github.com/goplus/rescratch/pull/23) 实现；合并前请在 PR 分支验证，不代表上游 main 已提供服务。[M1 接口文档设计](../M1接口文档设计.md) 包含后续历史、文件和导出等设计，不表示全部路由已实现。启动及数据库/fixture 配置见 [开发说明](../开发说明.md#9-web-server-第一阶段)。

## 通用约定

- 业务前缀 `/api/v1`，健康检查使用 `/health/*`。
- JSON 使用 lower camelCase，例如 `projectId`、`versionId`、`requestId`；时间为 RFC 3339，服务按 UTC 运行。
- ID 和计数为 JSON 整数，客户端须保留 int64 精度，避免 JavaScript Number 对大整数的精度损失。
- 列表数据放 `items`，空集合为 `[]`。未知可选字段省略，真实 0 和 false 保留。
- marker 是不透明分页位置，原样回传，不解析或自行构造。
- 本阶段四个 GET 均未要求认证；管理路由尚未开放，不将后续设计的 401/403 写成已实现行为。
- 已注册接口使用 GET 以外方法（含 HEAD）返回 `405 METHOD_NOT_ALLOWED`，并带 `Allow: GET`；未注册路径返回 `404 ROUTE_NOT_FOUND`。
- 业务查询上下文上限 10 秒，就绪依赖查询上限 3 秒。
- 不要求请求正文，不触发 Scratch 请求、文件版本写入或自动补件。

### 响应头

| 响应头 | 当前值或含义 |
| --- | --- |
| `Content-Type` | `application/json; charset=utf-8` |
| `X-Request-ID` | 每次请求新生成的 UUID，不回显用户提供的值 |
| `X-Content-Type-Options` | `nosniff` |
| `Cache-Control` | `no-store` |
| `X-Rescratch-Data-Source` | `postgres` 或 `fixture`，表示装配的读取模式 |

fixture 是显式离线合成数据；真实查询失败不会自动回退到 fixture。文档成功示例基于 [离线样例](../../testdata/web/projects.json)，不是真实 Scratch 归档。

### 错误响应

```json
{
  "code": "INVALID_ARGUMENT",
  "message": "limit must be between 1 and 200",
  "requestId": "00000000-0000-4000-8000-000000000001"
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `code` | string | 稳定错误码，客户端据此判断 |
| `message` | string | 英文错误说明，不回显数据库错误或凭据 |
| `requestId` | string | 与本次 `X-Request-ID` 响应头一致；示例为占位值 |

HTTP 状态和错误码见各专题。客户端不要依赖 message 的固定文字。

## 维护约定

新增或修改路由时，同步实际 DTO、对应专题和本入口。每个参数、字段及错误码都要有 handler/DTO 依据，并提供可调用示例。未实现能力保留在设计文档，不混入实现清单。
