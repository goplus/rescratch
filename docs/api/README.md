# rescratch API 文档

本目录记录已实现接口，按模块维护实体、参数、响应示例、错误码和行为限制。组织方式参考 LAS 的 `docs/api/`，协议使用 rescratch 自身约定。

## 文档入口

| 模块 | 文档 | 当前范围 |
| --- | --- | --- |
| Web Server | [项目查询](web/projects.md) | 项目搜索、状态和源码筛选、排序分页、项目详情 |
| Web Server | [版本历史](web/versions.md) | 历史分页、版本引用解析、历史详情和版本素材清单 |
| Web Server | [文件与预览](web/files.md) | 启用 Storage 后读取原始项目文件、素材、当前与历史缩略图 |
| Web Server | [单版本导出](web/export.md) | 固定清单 ZIP、缺件说明与弱 ETag |
| Web Server | [采集状态与运行管理](web/collection-runs.md) | 采集状态公开查询、Bearer 管理鉴权、跨轮次结果、最近收录和真实请求审计统计 |
| Web Server | [健康检查](web/health.md) | 存活检查、查询依赖就绪检查 |
| Sync | [私有任务接口](sync.md) | 接收调度端提交的作品 ID，查询任务进度、发布回执、请求统计和[采集阶段耗时](sync.md#采集阶段耗时) |
| Catalog | [归档成果交接](catalog.md) | 查询作品状态、发布观察、重放和查询固定回执 |
| Storage | [私有归档接口](storage.md) | 本地或 Kodo 对象、快照提交、固定版本读取 |

调度端通过 [Sync 任务接口](sync.md) 提交作品 ID。Sync 通过 [Storage](storage.md) 上传对象，通过 [Catalog](catalog.md) 发布作品并取得回执。Git Server 启用对象存储后可直接提供 Web 文件和 ZIP 导出。管理端通过 Sync 的只读接口查询采集轮次及跨轮次结果，公开作品读取可以在 Sync 停机期间继续使用。独立内容域的部署约定见[开发说明](../开发说明.md#11-web-server-第三阶段)。

下述通用约定适用于 Web 接口。Storage 私有路由使用 [归档接口专题](storage.md) 中的约定。

## 通用约定

- 业务前缀 `/api/v1`，健康检查使用 `/health/*`。
- JSON 使用 lower camelCase，例如 `projectId`、`versionId`、`requestId`；时间为 RFC 3339，服务按 UTC 运行。
- ID 和计数为 JSON 整数，客户端须保留 int64 精度，避免 JavaScript Number 对大整数的精度损失。
- 列表数据放 `items`，空集合为 `[]`。未知可选字段省略，真实 0 和 false 保留。
- marker 是不透明分页位置，原样回传，不解析或自行构造。
- 公开项目和采集状态 GET 均可匿名访问。`/api/v1/admin/*` 先进行 Bearer 认证，返回 401/403/503 的规则见管理专题。未设置 RESCRATCH_ADMIN_TOKEN 时管理查询拒绝访问。
- 已注册接口使用 GET 以外方法（含 HEAD）返回 `405 METHOD_NOT_ALLOWED`，并带 `Allow: GET`；未注册路径返回 `404 ROUTE_NOT_FOUND`。管理前缀 `/api/v1/admin/*` 先鉴权：未认证时优先返回 401，认证通过后才适用上述 404/405 规则。
- 业务查询及文件定位查询上限 10 秒，就绪依赖查询上限 3 秒。文件正文使用独立的流上下文，按读写进度刷新 30 秒空闲超时，不受查询的 10 秒或普通响应的 30 秒总写入期限截断；客户端断开仍会取消读取。
- 不要求请求正文，不触发 Scratch 请求、文件版本写入或自动补件。

### 响应头

| 响应头 | 当前值或含义 |
| --- | --- |
| `Content-Type` | 查询为 `application/json; charset=utf-8`，文件按专题规则设置；304 无正文 |
| `X-Request-ID` | 每次请求新生成的 UUID，不回显用户提供的值 |
| `X-Content-Type-Options` | `nosniff` |
| `Cache-Control` | JSON、错误响应为 `no-store`；成功文件及 raw/ZIP 的 304 为 `private, no-cache`，允许浏览器私有缓存并在复用前校验 |
| `X-Rescratch-Data-Source` | `postgres` 或 `fixture`，表示装配的读取模式 |

fixture 是显式离线合成数据；真实查询失败不会自动回退到 fixture。文档成功示例基于 [离线样例](../../testdata/web/projects.json)，不是真实 Scratch 归档。

现有 `-fixture` 仅提供第一阶段列表、详情及健康检查的样例能力。阶段二路由仍已注册，但未装配 HistoryReader，合法请求返回 `503 SERVICE_UNAVAILABLE`（参数错误仍返回 400，方法错误仍返回 405），不是路由不存在的 404；本地这类 503 表示没有历史查询能力，不代表数据库故障。fixture 的 `/health/ready` 只检查已装配的基础 reader，可返回 200，不表示历史或文件可用。阶段二样例位于自动化测试中。fixture 仅用于开发联调，正式上线前删除运行模式、相关参数和离线联调样例，同步调整测试与文档。

fixture 也不提供导出或采集运行假数据：合法导出请求因没有 ExportReader 返回 503；管理请求未认证为 401，有效认证后因没有 AdminReader 返回 503。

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
| `details` | object，可省略 | 已登记对象丢失时可返回 `reason: ARCHIVED_OBJECT_LOST`，不包含存储位置或凭据 |

HTTP 状态和错误码见各专题。客户端不要依赖 message 的固定文字。

## 维护约定

新增或修改路由时，同步实际 DTO、对应专题和本入口。每个参数、字段及错误码都要有 handler/DTO 依据，并提供可调用示例。未实现能力保留在设计文档，不混入实现清单。
