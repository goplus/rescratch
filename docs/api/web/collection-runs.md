# 管理端采集运行 API

用于运行列表、采集报告、失败/缺件排查、最近收录和请求成本统计。Web 通过只读令牌向 Sync 查询轮次和采集结果，通过只读数据库账号查询 Catalog 发布回执。实现：[DTO](../../../api/web/collection.go)、[鉴权与路由](../../../internal/web/http/admin.go)、[Web 代理](../../../internal/web/http/sync_admin.go)、[Sync 查询](../../../internal/sync/http/reports.go)、[最近收录查询](../../../internal/web/query/archive_events.go)。

## 管理认证

所有 `/api/v1/admin/*` 路由先校验 `Authorization: Bearer <token>`，再处理参数和查询。

- 命令行服务从环境变量 `RESCRATCH_ADMIN_TOKEN` 读取 token，不接受 URL、命令行 token 值或 JSON 正文传入凭据。
- token 长度为 16～4096 字节，不能包含空格、制表符或换行；Authorization 长度上限为 `Bearer ` 前缀长度加 4096 字节。部署应生成足够随机的 token，长度校验不代表随机性验证。
- 未配置时管理接口拒绝访问，返回 401。显式配置为空、长度不在上述范围或包含上述空白字符的 token 会使启动失败，错误不回显内容。
- 缺少/错误/重复 Authorization 返回 `401 UNAUTHENTICATED`，带 `WWW-Authenticate: Bearer`。内存 token 比较使用定长摘要和常量时间比较。
- 默认配置 token 代表管理员身份。同服务可注入 AdminAuthorizer，身份有效但无管理权限时返回 `403 PERMISSION_DENIED`，认证依赖故障返回 503。
- 正式部署通过 HTTPS 提供服务，TLS 可在部署网关终止；本地仍默认监听 127.0.0.1。内容域 handler 不挂载管理路由。

以下命令假定当前终端已安全设置 RESCRATCH_ADMIN_TOKEN；不要把实际 token 粘贴进日志、Issue 或代码。

```bash
curl -H "Authorization: Bearer ${RESCRATCH_ADMIN_TOKEN}" 'http://127.0.0.1:8080/api/v1/admin/collection-runs?limit=20'
```

所有接口仅支持 GET，响应 JSON 使用 no-store。runId 必须为非零、带连字符的小写标准 UUID；没有查询正文，不接受未知/重复参数。

## 运行列表与详情

| 方法与路径 | 用途 |
| --- | --- |
| GET /api/v1/admin/collection-runs | 管理端运行列表，查看每轮规模、进度和结果 |
| GET /api/v1/admin/collection-runs/{runId} | 查看单轮的状态计数和限速/暂停事件 |

运行列表的 `limit` 默认 50，取值 1～200，允许前导零。`marker` 首页省略或为空，后续原样回传 `nextMarker`，最多 4096 字符。按 `(startedAt DESC, runId DESC)` 排序，游标包含两项排序键。运行详情不接受查询参数。

运行列表返回 `{"items": [...], "limit": 50, "nextMarker": "..."}`，无结果为 []，末页省略 nextMarker；详情直接返回下面的运行对象。

| 字段 | JSON 类型 | 数据来源/含义 |
| --- | --- | --- |
| runId | string(uuid) | 运行身份 |
| configSha256 | string 或 null | 固定清单的原始文件摘要，其他来源可为空 |
| configuredProjectCount | integer(int64) | 配置样本数量 |
| status | string | running / succeeded / failed / cancelled |
| startedAt | string(date-time) | 运行开始时间 |
| finishedAt | string(date-time)，可省略 | 尚未结束时省略 |
| pendingCount / collectingCount | integer(int64) | 逐项结果表中的待处理/处理中数量 |
| completeCount / partialCount | integer(int64) | 完整/确认缺件的数量 |
| inaccessibleCount / failedCount | integer(int64) | 不可访问/处理失败的数量 |
| throttleCount / pauseCount | integer(int64) | 本轮记录的降速/暂停次数 |
| phaseCounts | object，可省略 | 按 checking、downloading、uploading 和 publishing 统计最近执行阶段的项目数 |
| controlEvents | object[] | 按存储顺序返回控制事件，没有为 [] |

六种状态计数从 collection_run_results 聚合，正常初始化后合计为 configuredProjectCount；不按成功率倒推数量。控制事件字段为 at、action、reason、previousRps、newRps，action 为 throttle / pause / resume。未记录的 at、previousRps、newRps 省略；真实速率 0 保留，不补造零时间或零速率。响应不返回配置路径、内部 notes、对象位置或 token。

## 运行内项目结果

```text
GET /api/v1/admin/collection-runs/{runId}/results
```

| 查询参数 | 类型/默认值 | 含义 |
| --- | --- | --- |
| status | string，可选 | pending / collecting / complete / partial / inaccessible / failed；空串等同省略 |
| limit | integer，默认 50 | 1～200，允许前导零，显式空值无效 |
| marker | string，可选 | 绑定 runId 与 status，不能跨轮次、筛选条件或与运行列表混用 |

按 projectId 升序，返回 items、limit 及有下一页才出现的 nextMarker。项目可以尚未出现在公开项目列表，例如首次返回 404 的样本仍可在本轮结果中找到。

每项带上最近执行阶段 phase（未开始为 null），取得发布回执时附 `receipt`，保留保存时的字段和值。尚未取得回执时省略该字段。其余字段为 projectId、status、versionId（可省略）、missingAssetCount、missingAssets、attemptCount、errorCode（可省略）、startedAt/finishedAt（可省略）、relatedCollection（可省略，含作者身份及头像状态和一级评论采集统计，见 [Sync 说明](../sync.md)）。missingAssets 每项含 md5ext 和 reason；无缺件为 []，数量与 missingAssetCount 一致。attemptCount 记已开始的项目处理次数，首次开始为 1，未领取为 0；不等同 HTTP 重试次数。

结果取当轮事实，后续补件不改写历史 missingAssets，不用当前版本完整性覆盖旧轮次。

## 跨轮次采集结果

`GET /api/v1/admin/collection-results` 按作品任务的 `finishedAt` 查询所有轮次。同一作品在不同轮次分别结算时各计一次。

| 参数 | 规则 |
| --- | --- |
| `from`、`to` | RFC 3339 时间，使用 `[from, to)` 且 `from < to`。省略 `to` 时取当前时间，省略 `from` 时取 `to` 前 24 小时。 |
| `status` | `complete`、`partial`、`inaccessible`、`failed`。空串或省略时返回所有终态。筛选只影响 `items`。 |
| `limit` | 默认 50，可取 1～200。 |
| `marker` | 原样传入上一页 `nextMarker`。游标保留首页实际使用的时间窗、状态和分页位置。后续页可以省略窗口和状态，显式更换任一项返回 `400 INVALID_MARKER`。 |

按 `finishedAt`、`runId`、`projectId` 倒序排列。响应以 UTC 返回 `from`、`to` 和 `finishedAt`。`counts` 的四个字段统计整个窗口。无结果时返回 200、各计数为零以及 `items: []`。若筛选后无明细，`counts` 仍保留全窗口计数。`phase` 未记录时是 `null`，`errorCode` 无值时省略，末页省略 `nextMarker`。

以下固定时间窗可用于联调，响应是 PostgreSQL 端到端测试数据的示例。

```sh
curl -H "Authorization: Bearer ${RESCRATCH_ADMIN_TOKEN}" \
  'http://127.0.0.1:8080/api/v1/admin/collection-results?from=2026-12-06T08:00:00Z&to=2026-12-07T08:00:00Z&status=failed&limit=1'
```

```json
{
  "from": "2026-12-06T08:00:00Z",
  "to": "2026-12-07T08:00:00Z",
  "counts": {
    "complete": 1,
    "partial": 1,
    "inaccessible": 1,
    "failed": 3
  },
  "items": [
    {
      "runId": "00000000-0000-0000-0000-000000000012",
      "projectId": 9007199254740993,
      "status": "failed",
      "phase": "publishing",
      "attemptCount": 2,
      "finishedAt": "2026-12-07T06:20:10.000123Z",
      "errorCode": "ARCHIVE_UNAVAILABLE"
    }
  ],
  "limit": 1,
  "nextMarker": "<使用实际响应中的游标>"
}
```

## 采集状态页

「采集状态」与作品页共享访问权限，打开后直接加载最新轮次、最近失败和调度提交。页面在前台时默认每 5 分钟更新最近失败，返回页面或恢复网络连接时也会刷新。每次刷新以服务端当前时间重新查询过去 24 小时的首屏。再次加载更多时沿用该次查询的时间窗。页面用浏览器所在时区展示窗口。点击失败记录的轮次编号可查看该轮的失败列表。收到 `404 COLLECTION_RUN_NOT_FOUND` 时显示「采集轮次不存在。」并隐藏重试按钮。其他 404 或 503 显示「采集状态加载失败。」并提供重试按钮。

| GET 路径 | 返回内容 |
| --- | --- |
| `/api/v1/collection-runs` | 按开始时间倒序分页的轮次状态、起止时间和进度计数 |
| `/api/v1/collection-runs/{runId}` | 单轮状态、起止时间和进度计数 |
| `/api/v1/collection-runs/{runId}/results` | 单轮失败列表，含作品 ID、阶段、尝试次数、完成时间和错误码 |
| `/api/v1/collection-results` | 最近 24 小时的终态计数和失败列表，分页沿用首屏时间窗口 |
| `/api/v1/archive-events` | 首次收录和新版本，按归档发布时间分页，默认查最近 24 小时 |
| `/api/v1/schedule/submissions` | 最新调度提交及可筛选的历史，含状态、时间、尝试次数、错误码和采集轮次链接 |

列表支持 `limit` 和 `marker`。两个结果列表的 `status` 默认为 `failed`，且只接受该值。请求审计、控制事件和发布回执通过管理接口查询。

## 调度提交状态

`GET /api/v1/admin/schedule/submissions` 使用现有管理端 Bearer 认证。按 `startedAt` 从新到旧排序，同一时刻按内部提交 ID 倒序。每条记录按调用方和 `clientRequestId` 去重。重试更新 `attemptCount`、`updatedAt` 和未确认的结果，保留首次的 `startedAt` 和已确认的轮次。

`GET /api/v1/schedule/submissions` 与其他公开采集状态查询共用访问权限，接受与 Web 管理接口相同的查询参数。两个 Web 接口中，只有管理接口返回内部请求标识 `clientRequestId`。

公开接口直接返回 `INVALID_PROJECT_LIST`、`RUN_ACTIVE`、`SCHEDULE_INTERRUPTED` 和 `SYNC_OUTCOME_UNCONFIRMED`，其他非空错误码统一返回 `SUBMISSION_ERROR`。管理接口返回原始诊断码。

| 参数 | 含义 |
| --- | --- |
| `status` | `submitting`、`accepted`、`failed` 或 `unknown`。省略时返回所有状态。 |
| `from`、`to` | RFC 3339，按 `startedAt` 匹配 `[from, to)`。首页默认无下界，`to` 默认取当前 UTC。 |
| `limit` | 默认 50，范围 1～200。 |
| `marker` | 翻页原样传入 `nextMarker`。可以省略首屏筛选，显式传入时须一致。筛选以每页查询时的当前状态为准。 |

响应返回实际使用的 `from`、`to`、`items` 和 `limit`。没有下界时 `from` 为 `null`。没有匹配记录时 `items` 为 `[]`，末页省略 `nextMarker`。只有 `accepted` 项带轮次编号，其余项的 `runId` 为 `null`。无错误时 `errorCode` 为 `null`。Sync 不可用时返回 `503 SERVICE_UNAVAILABLE`。

使用运行在默认端口的本地 Sync 和 Web。运行示例前，在当前终端设置与 Sync 一致的 `RESCRATCH_SCHEDULE_TOKEN`，以及 Web 查询使用的 `RESCRATCH_ADMIN_TOKEN`。从仓库根目录提交一份含重复 ID 的清单，使用此前未用过的请求 ID。Schedule 登记提交后会因清单校验失败返回非零状态。

```sh
printf '42\n42\n' > /tmp/rescratch-invalid-ids.txt
go run ./cmd/rescratch-schedule -ids /tmp/rescratch-invalid-ids.txt -request-id bad-list-demo
curl -H "Authorization: Bearer ${RESCRATCH_ADMIN_TOKEN}" \
  'http://127.0.0.1:8080/api/v1/admin/schedule/submissions?status=failed&limit=1'
```

新建样例库的响应如下。时间以实际运行结果为准。

```json
{
  "items": [
    {
      "clientRequestId": "bad-list-demo",
      "status": "failed",
      "runId": null,
      "attemptCount": 1,
      "startedAt": "2026-12-08T06:00:00Z",
      "updatedAt": "2026-12-08T06:00:01Z",
      "errorCode": "INVALID_PROJECT_LIST"
    }
  ],
  "limit": 1,
  "from": null,
  "to": "2026-12-08T06:00:02Z"
}
```

## 最近收录与新版本

`GET /api/v1/admin/archive-events` 使用管理令牌。`GET /api/v1/archive-events` 提供状态页所需的公开只读字段。

[归档事件 DTO](../../../api/web/archive_events.go) · [HTTP handler](../../../internal/web/http/archive_events.go)

| 参数 | 含义 |
| --- | --- |
| `kind` | 必填。`first_archive` 为作品首次归档源码，`new_version` 为同一作品随后首次归档的其他源码版本。 |
| `from` | 仅管理端接受，格式为 RFC 3339，省略时无下界。公开端由服务端取 `to` 前 24 小时。窗口为 `[from, to)`，管理端显式传入 `from >= to` 时返回 `400 INVALID_ARGUMENT`。 |
| `to` | RFC 3339。首页省略时使用请求时的 UTC 时间。公开端接受历史 `to`，每次查询该时刻前 24 小时。回传上次响应的 `to` 可重新加载同一窗口的首页。 |
| `limit` | 每页独立指定，范围 1～200，省略时使用 50。 |
| `marker` | 翻页时保持原 `kind` 并回传 `nextMarker`。游标固定首页时间窗和续读位置。若同时传入时间边界，必须与首页一致。 |

列表按 `publishedAt` 从新到旧排列，同一时刻按观察 ID 倒序。一个作品的每个源码版本只取 Catalog 第一次成功提交源码的固定回执。首次收录和新版本按完整的 Catalog 回执历史判定。素材补齐后，旧事件仍显示首次归档时的状态和时间。缩略图失败但源码成功提交时，事件保留回执的 `failed` 状态。

启动本地 archive 和 Web，在终端设置归档发布令牌 `RESCRATCH_STORAGE_TOKEN`，再用[样例发布脚本](../../../web/e2e/collection_status_publish.py)提交两个源码版本并补齐首个版本。[浏览器验收脚本](../../../web/e2e/collection_status_e2e.py)的 `--live` 模式会读取已发布的数据。

```bash
python web/e2e/collection_status_publish.py http://127.0.0.1:8092
```

以下为该样例的响应，时间取实际查询与发布时间。

```bash
curl -H "Authorization: Bearer ${RESCRATCH_ADMIN_TOKEN}" \
  'http://127.0.0.1:8080/api/v1/admin/archive-events?kind=first_archive&limit=1'
```

```json
{
  "from": null,
  "to": "2026-12-08T02:55:31.256395Z",
  "items": [{
    "kind": "first_archive",
    "projectId": 9007199254740993,
    "versionId": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
    "publishedAt": "2026-12-08T02:54:33.770093Z",
    "collectionStatus": "partial",
    "runId": null
  }],
  "limit": 1
}
```

同一组数据用 `GET /api/v1/archive-events?kind=new_version&limit=1` 查询，`items` 返回以下一条事件。

```json
{
  "kind": "new_version",
  "projectId": 9007199254740993,
  "versionId": "257c1be96ae69f4b01c2c69bdb6d78605f59175819fb007d0bf245bf48444c4a",
  "publishedAt": "2026-12-08T02:54:33.818857Z",
  "collectionStatus": "complete"
}
```

直接导入在管理响应中返回 `runId: null`，公开响应省略 `runId`。使用 `projectId` 和 `versionId` 可打开对应源码版本。空结果返回 `items: []`，末页省略 `nextMarker`。无效参数返回 `400 INVALID_ARGUMENT`，无效游标返回 `400 INVALID_MARKER`。读取器未装配、归档回执列权限不足、已识别的数据库连接故障或查询超时返回 `503 SERVICE_UNAVAILABLE`。未分类的查询或数据错误返回 `500 INTERNAL_ERROR`。

## 请求审计统计

```text
GET /api/v1/admin/collection-runs/{runId}/request-stats
```

不接受查询参数，返回 runId 和 items。仅返回实际存在的 endpointKind 分组，按名称排序；整轮无请求时 items=[]，不补造空分组。

| 字段 | JSON 类型 | 口径 |
| --- | --- | --- |
| endpointKind | string | metadata / project_file / asset / asset_backup / thumbnail / avatar / comments |
| requestCount | integer(int64) | 实际请求次数，包含重试 |
| status2xxCount / status404Count / status429Count / status5xxCount | integer(int64) | 对应 HTTP 状态的尝试数；未知状态不归入任何组 |
| firstByteP50Ms / firstByteP95Ms | integer(int64) 或 null | 有效首字节耗时的离散分位数 |
| durationP50Ms / durationP95Ms | integer(int64) 或 null | 有效总耗时的离散分位数 |
| responseBytes | integer(int64) | 已知响应字节之和，未知项不计；无已知项为 0，不表示每次请求实际零字节 |
| retryCount | integer(int64) | retry_number > 0 的尝试数，不累加重试序号 |

分位数使用 PostgreSQL percentile_disc，排除 NULL/无效负值；四个分位数字段始终返回，无样本为 null，实测 0 毫秒为 0。首字节与总耗时分别计算，不用一个字段推断另一个。响应不返回审计目标、上游 URL、token 或原始错误文本。

管理代理每次向 Sync 获取最新统计。查询失败短暂缓存一秒，客户端取消不缓存。

## 错误与对接

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | INVALID_ARGUMENT | UUID、时间窗、状态、limit、未知/重复参数无效 |
| 400 | INVALID_MARKER | 游标格式、资源或筛选条件不匹配 |
| 401 | UNAUTHENTICATED | 无有效认证或未配置鉴权 |
| 403 | PERMISSION_DENIED | 身份有效但无管理权限 |
| 404 | COLLECTION_RUN_NOT_FOUND | 指定运行不存在 |
| 405 | METHOD_NOT_ALLOWED | GET 之外方法，认证通过后判断 |
| 500 | `INTERNAL_ERROR` | 授权器或运行查询返回未归类错误，响应不含原始错误信息 |
| 503 | SERVICE_UNAVAILABLE | 查询读取器未装配、已确认的查询或认证依赖故障、请求超时 |

Web 通过 `sync.url` 配置 Sync 地址，以 `sync.reader_token_env` 指定的环境变量查询轮次和跨轮次结果。管理 API 客户端使用 `admin.token_env` 指定的环境变量。Sync 停机时，依赖 Sync 的轮次、结果和统计查询返回 503。最近收录仍从 Web 的只读数据库查询。
