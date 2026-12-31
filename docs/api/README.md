# rescratch API 文档

本目录记录已实现接口，按模块维护实体、参数、响应示例、错误码和行为限制。组织方式参考 LAS 的 `docs/api/`，协议使用 rescratch 自身约定。

[Discovery 检查点客户端与模拟联调](discovery-checkpoints.md)说明 #210 站点契约的调用方式。Core 服务端仍待配套。

## 文档入口

| 模块 | 文档 | 当前范围 |
| --- | --- | --- |
| Scheduler Core | [Executor Pull/Push](scheduler-pull.md) · [站点 Go 接口](../开发说明.md#core-的六个调度组) | 任务领取、任务提交、查询、事件订阅及按任务类型读取默认用量 |
| Web Server | [项目查询](web/projects.md) | 项目搜索、状态和源码筛选、排序分页、项目详情 |
| Web Server | [作者头像](web/discussion.md) | 查询可见作品的作者头像 |
| Web Server | [版本历史](web/versions.md) | 历史分页、版本引用解析、历史详情和版本素材清单 |
| Web Server | [文件与预览](web/files.md) | 通过 archive 读取原始项目文件、素材、当前与历史缩略图 |
| Web Server | [单版本导出](web/export.md) | ZIP 归档、原生 Scratch 作品、缺件说明与弱 ETag |
| Web Server | [采集状态与运行管理](web/collection-runs.md) | 公开查询采集状态、跨轮次结果和最近收录，Bearer 管理接口提供内部请求标识及请求审计统计 |
| Web Server | [健康检查](web/health.md) | 存活检查、查询依赖就绪检查 |
| Executor | [私有执行接口](executor.md) | 旧版执行器的采集任务，查询执行历史、发布回执和请求统计 |
| Archive | [Scratch 1、2、3 作品归档](archive-integration.md) | 源码直传、双空间按需回源、版本查询与缺件补偿 |
| Archive | [原仓库协议参考](archive.md) | 仅供迁移时对照，作品归档以新接入指南为准 |

Discovery 通过 Scheduler Core 提交任务，Executor 向 [Archive](archive-integration.md) 上传对象并发布作品。Web 用只读账号查询作品，向 archive 请求文件，向 Executor 查询执行历史。第三方可按[接入指南](archive-integration.md)完成元数据发布、源码直传和回执查询。独立内容域见[开发说明](../开发说明.md#11-web-server-第三阶段)。

下述通用约定适用于 Web 接口。Storage 私有路由使用 [接入指南](archive-integration.md) 中的约定。

## 通用约定

- 业务前缀 `/api/v1`，健康检查使用 `/health/*`。
- JSON 使用 lower camelCase，例如 `projectId`、`versionId`、`requestId`；时间为 RFC 3339，服务按 UTC 运行。
- ID 和计数为 JSON 整数，客户端须保留 int64 精度，避免 JavaScript Number 对大整数的精度损失。
- 列表数据放 `items`，空集合为 `[]`。未知可选字段省略，真实 0 和 false 保留。
- marker 是不透明分页位置，原样回传，不解析或自行构造。
- 公开项目和采集状态 GET 均可匿名访问。`/api/v1/admin/*` 先进行 Bearer 认证，返回 401/403/503 的规则见管理专题。未设置 RESCRATCH_ADMIN_TOKEN 时管理查询拒绝访问。
- 已注册接口使用 GET 以外方法（含 HEAD）返回 `405 METHOD_NOT_ALLOWED`，并带 `Allow: GET`；未注册路径返回 `404 ROUTE_NOT_FOUND`。管理前缀 `/api/v1/admin/*` 先鉴权：未认证时优先返回 401，认证通过后才适用上述 404/405 规则。
- 普通业务查询和源码定位上限 10 秒，素材、缩略图及头像定位与预读取上限 25 秒，就绪依赖查询上限 3 秒。文件正文使用独立的流上下文，按读写进度刷新 30 秒空闲超时，不受查询的 10 秒或普通响应的 30 秒总写入期限截断；客户端断开仍会取消读取。
- 不要求请求正文，不触发 Scratch 请求、文件版本写入或自动补件。

### 响应头

| 响应头 | 当前值或含义 |
| --- | --- |
| `Content-Type` | 查询为 `application/json; charset=utf-8`，文件按专题规则设置；304 无正文 |
| `X-Request-ID` | 每次请求新生成的 UUID，不回显用户提供的值 |
| `X-Content-Type-Options` | `nosniff` |
| `Cache-Control` | JSON、错误响应为 `no-store`；成功文件及 raw/导出的 304 为 `private, no-cache`，允许浏览器私有缓存并在复用前校验 |
| `X-Rescratch-Data-Source` | `postgres` 或 `fixture`，表示装配的读取模式 |

fixture 是显式离线合成数据；真实查询失败不会自动回退到 fixture。文档成功示例基于 [离线样例](../../testdata/web/projects.json)，不是真实 Scratch 归档。

Web 的 `fixture.path` 提供离线作品列表、详情和健康检查。生产配置启动时校验历史查询、对象读取、文件校验状态及导出依赖。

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

归档客户端、请求、回执和传输错误由 `api/archive` 提供。归档内核与接口通过 `api/archivebase` 共用枚举值，HTTP 适配层转换请求和领域记录。[归档接口与授权](archive-integration.md)

- [Executor 私有接口](executor.md) · [进度领取、重试和报告隔离](executor.md#对账控制)
