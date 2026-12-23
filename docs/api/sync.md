# Sync 私有任务接口

调度端向 Sync 提交作品 ID，使用返回的轮次编号查询每个作品的结果。Web 管理接口通过同一组只读接口查运行情况。两端使用各自的令牌。

## Executor 兼容入口

`rescratch-executor` 和 `rescratch-sync` 提供本页相同的路径、鉴权、请求体、响应及错误码。两者默认都监听 `127.0.0.1:8091`。切换时先停止 Sync，让 Executor 接管原端口，网关仍转发 `/internal/v1/sync/*`。本入口暂未开放 Core 派发接口。

可直接指定原 Sync 的完整配置文件。使用 [Executor 示例](../../config/rescratch-executor.example.yaml) 时，调度令牌默认从 `RESCRATCH_EXECUTOR_CORE_TOKEN` 读取，只读令牌从 `RESCRATCH_EXECUTOR_READ_TOKEN` 读取。将令牌值分别与原调用方对齐，详见[启动与切换说明](../开发说明.md#executor-兼容入口)。

```sh
go run ./cmd/rescratch-executor -config config/rescratch-sync.local.yaml
```

## 启动与提交

应用数据库迁移和服务授权后，复制 [Sync YAML 示例](../../config/rescratch-sync.example.yaml) 为 `config/rescratch-sync.local.yaml`，使用 `rescratch_sync` 数据库账号，并将 `archive.url` 改为部署处 archive 的私有 HTTP/HTTPS 地址。在 Sync 的环境里设置 YAML 的 `database.password_env`、`archive.publisher_token_env` 和 `auth.*_token_env` 指定的变量。默认名称分别为 `RESCRATCH_SYNC_DATABASE_PASSWORD`、`RESCRATCH_STORAGE_TOKEN`、`RESCRATCH_SCHEDULE_TOKEN` 和 `RESCRATCH_SYNC_READ_TOKEN`。令牌长度须在 16～4096 字节之间且不含空格、制表符、回车或换行。真实上游请求使用固定 User-Agent `rescratch`，秘密只从环境变量读取。

```sh
go run ./cmd/rescratch-sync -config config/rescratch-sync.local.yaml
```

Sync 的 `archive.url` 使用部署处 archive 的私有地址，支持显式配置 HTTP/HTTPS。Sync 通过 `server.listen` 监听回环 HTTP；跨机推荐由网关或内部 CA 提供 HTTPS，明文 HTTP 须经部署方保护的内部链路传输 Bearer 令牌，不自动降级。离线联调可将 `scratch.fixture_url` 设为受信的本机 HTTPS 测试源。

采集按三段流水线调度，各段并发由 `collection` 配置决定：

| YAML 字段 | 默认 | 作用 |
| --- | ---: | --- |
| `workers` | 2 | 作品并发。恢复已存在的轮次同样以本次启动读取的值为准，写入该轮 `worker_count`，被替换的旧值记入 `worker_count_previous`。 |
| `metadata_workers` | 2 | 元数据检查并发。一个作品的元数据还没返回时，其他作品可以继续发出请求并进入采集。 |
| `asset_workers` | 8 | 全轮共享的素材并发。同一作品的素材和不同作品的素材共用这个池，作品只等自己的素材。 |
| `project_time_budget` | `0s` | 单作品时间预算，Go duration 写法（例如 `30m`），`0s` 表示不限制。超时的作品结算为 `failed/COLLECTION_BUDGET_EXCEEDED`；已保存发布计划的作品保留计划，按原发布编号等待重放。 |
| `requests_per_second` | 1 | Sync 实例发往 Scratch 的合计请求上限。三个并发参数只决定本机调度，所有阶段仍逐个经过同一个限速器，并发度不改变每秒请求上限。 |
| `max_projects_per_run` | 1,000 | 单轮允许提交的作品数上限。 |

真实批量验收按 [#4 的上游基线](https://github.com/goplus/rescratch/issues/4) 执行；三个 worker 配置取值 1～64。YAML 在进程启动时读取一次，修改后须重启服务。

在调度端设置 `RESCRATCH_SCHEDULE_TOKEN` 后，从仓库根目录提交固定清单：

```sh
go run ./cmd/rescratch-schedule -sync-url http://127.0.0.1:8091 -request-id fixed-list-first-pass
```

默认使用 `config/m1-project-ids.txt` 并核对同目录的 SHA-256 清单和 1,000 条记录。小样本可用 `-ids testdata/project-ids.txt` 或其他每行一个正整数的文件，`-sha256-file` 可指定预期摘要。Schedule 在读清单前向 Sync 登记提交，登记失败时退出。首次成功后输出轮次编号和结果路径。超时重试用原请求编号和原清单，发起新一轮用新编号。

基础区间模式只需要提供闭区间两端：

```sh
go run ./cmd/rescratch-schedule -start-id 10000 -end-id 200000
```

CLI 固定按每批 1,000 个连续 ID 顺序提交，最后一批直接提交剩余 ID，因此 Sync 的 `collection.max_projects_per_run` 必须至少为 1,000。它等待当前 Sync 轮次进入终态后再提交下一批。`partial` 和 `inaccessible` 是有效终态，会记录计数并继续；轮次为 `failed/cancelled` 或轮次详情的 `failedCount` 大于零时停止后续批次。

每次 CLI 执行自动生成 execution UUID，并用于该次执行的全部批次请求 ID；重新执行同一区间会创建新一组轮次，可以重试已失败的批次。需要从失败点继续时，将 `-start-id` 设为失败批次的起始 ID。输出为文本日志。轮次查询从 2 秒开始退避到最多 30 秒，网络错误、429 和 5xx 最多连续重试 5 次，其他 4xx 立即停止。Scratch 的 429、`Retry-After` 和上游降速仍由 Sync 负责，Scheduler 不修改采集速率。

## 请求与返回

请求使用 `Authorization: Bearer <token>`。令牌确定提交方身份。调度令牌可以读写任务，只读令牌只允许查询。

| 方法与路径 | 行为 |
| --- | --- |
| `POST /internal/v1/sync/runs` | 提交一批 ID。请求 JSON 为 `{"clientRequestId":"sample-1","source":"fixed-list","projectIds":[382035329]}`，文件来源可附 `configSha256`（原文件字节摘要）。 |
| `GET /internal/v1/sync/runs` | 按开始时间和轮次编号倒序分页。 |
| `GET /internal/v1/sync/runs/{runId}` | 返回状态、项目总数、各终态计数、最近阶段计数、控制事件及起止时间，`workerCount` 是本轮实际生效的作品并发，`workerCountPrevious` 只在启动参数替换过旧值时出现。直接提交的列表没有文件摘要，`configSha256` 为 `null`。 |
| `GET /internal/v1/sync/runs/{runId}/results` | 按作品 ID 升序分页，可按 `status` 筛选。每项包含当轮缺件、最近阶段、适用的错误码及已取得的固定发布回执。 |
| `GET /internal/v1/sync/collection-results` | 按作品完成时间跨轮次读取四种终态计数和分页明细。参数与响应见[跨轮次采集结果](web/collection-runs.md#跨轮次采集结果)。 |
| `GET /internal/v1/sync/schedule/submissions` | 按首次发起时间查询调度提交。查询参数和分页格式见 [Web 调度提交状态](web/collection-runs.md#调度提交状态)。每项返回 `clientRequestId` 和原始 `errorCode`。数据库不可用时返回 `503 SYNC_UNAVAILABLE`。 |
| `POST /internal/v1/sync/schedule/submissions` | Schedule 登记提交、标记即将发送清单、写入所见的结果。使用调度令牌。 |
| `GET /internal/v1/sync/runs/{runId}/stage-stats` | 返回六类操作和三类等待已提交的样本数、累计毫秒和最长单次毫秒。 |
| `GET /internal/v1/sync/runs/{runId}/request-stats` | 按实际上游请求汇总次数、错误、重试、流量及耗时；未观测到的分位数为 `null`。 |

`clientRequestId` 和 `source` 均必填。两者最长 128 字节，首尾须无空白，内容须无控制字符。

首次提交返回 `202` 和 `runId/status/projectCount/resultsPath`。同一提交方使用相同编号和同一组 ID 返回 `200` 和原轮次，排序及重试时的来源名称不影响匹配。批内重复、非正整数、空列表或超过 `collection.max_projects_per_run`（默认 1,000）均整批返回 `400 INVALID_ARGUMENT`。同号更换 ID 集合返回 `409 REQUEST_MISMATCH`，另一轮仍在运行时提交新编号返回 `409 RUN_ACTIVE`。

分页参数为 `limit`（1～200，默认 50）及上一页的 `nextMarker`。末页省略 `nextMarker`。任务尚未执行时 `phase` 为 `null`，当轮没有缺件时 `missingAssets` 为 `[]`，取得回执前省略 `receipt`。已结算的回执直接从 Sync 的结果表读取。

Sync 调用 Catalog 收到 401 时会重试。发布计划沿用原发布编号和请求内容，累计三次 401 后将该项目标记为 `failed` 并记录原因码。尚未生成发布计划时，认证重试以该项目第三次处理为上限。Catalog 返回 403 时直接记录拒绝结果。

数据库列 `plan_reason` 记录发布前的采集决策，可取 `UNCHANGED`、`MODIFIED`、`PENDING_RETRY`、`ASSET_GAP`、`THUMBNAIL_MISSING`。失败诊断保存在独立的 `last_failure_reason` 列。

单个作品的失败只影响该作品。归档暂时不可用时，无计划的任务延后重领，等待期间 `phase` 为 `null`，第三次仍失败时结算为 `failed/ARCHIVE_UNAVAILABLE`。已保存计划且发布结果未知时，到期使用原编号重放。回执与请求不符时记 `PUBLICATION_RECEIPT_MISMATCH`。补传对象返回 401 也计入发布计划的认证失败次数。没有发布计划且连续 10 分 45 秒没有进展的任务，领取次数未用尽时退回 `pending`，用尽时结算为 `failed/NO_PROGRESS` 并保留最近执行阶段。补传收到 `400 OBJECT_HASH_MISMATCH` 时仅终止当前作品。归档重试耗尽后，可按 `run_id` 和 `project_id` 查询 `sync.collection_run_results.last_failure_reason`，例如 `HTTP_503`、`TIMEOUT` 或 `INVALID_RESPONSE`。

上游连接断开、调用超时和 5xx 属于任务级临时故障：元数据、源码、缩略图和素材主备源任一处遇到时，该作品在重试预算内退回 `pending`，只有预算用尽才结算为 `failed`。此时 `error_code` 保留上游码（`UPSTREAM_NETWORK_ERROR` 或 `UPSTREAM_HTTP_<状态码>`），`last_failure_reason` 记去掉前缀的短码（`NETWORK_ERROR`、`HTTP_503`）。明确的结论仍按原规则结算：元数据 404 或非公开记 `inaccessible`，源码 403 记 `PROJECT_FILE_FORBIDDEN`，素材主源与备用源都确认缺件才记缺件。

单作品超出 `collection.project_time_budget` 时结算为 `failed/COLLECTION_BUDGET_EXCEEDED`，`last_failure_reason` 记 `PROJECT_BUDGET_EXCEEDED`；已有发布计划的作品不丢计划，退回 `pending` 等原编号重放。预算从首次元数据检查开始，包含此后的排队和发布时间。

本轮因上游要求长时间暂停或数据库故障中止时，已领取但仍在检查阶段的作品退回 `pending` 并按领取次数延后重领；已进入采集的作品沿用上面的恢复流程。暂停到达前已经结算的作品保持原结果，不回退。

## Schedule 提交登记

使用同一个 `clientRequestId` 完成以下操作。每步成功返回 `200` 和本次尝试编号 `attempt`，首次登记的响应为 `{"attempt":1}`。`send` 和 `finish` 都须传入本次 `start` 返回的编号。

| 操作 | 请求字段 | 时机 |
| --- | --- | --- |
| `start` | `action`、`clientRequestId` | 读清单前。保留首次 `startedAt` 并递增尝试次数。 |
| `send` | 上述字段及 `attempt` | 调用 `POST /internal/v1/sync/runs` 前。 |
| `finish` | 上述字段及 `status`。受理时附 `runId`，失败或待确认时附 `errorCode`。 | Schedule 取得有效回执或结束尝试后。 |

读取清单、读取校验文件、摘要不符和清单格式不合法分别写入 `PROJECT_LIST_READ_FAILED`、`CHECKSUM_READ_FAILED`、`CHECKSUM_MISMATCH` 和 `INVALID_PROJECT_LIST`。无法登记发送时写入 `SUBMISSION_PREPARE_FAILED`，因取消中断时写入 `SCHEDULE_INTERRUPTED`。

Schedule 收到有效轮次回执时写入 `accepted`。Sync 的轮次接口明确拒绝时，Schedule 写入 `failed` 及拒绝码（`INVALID_ARGUMENT`、`UNAUTHENTICATED`、`PERMISSION_DENIED`、`REQUEST_MISMATCH`、`RUN_ACTIVE` 或 `UNSUPPORTED_MEDIA_TYPE`）。请求发出后若无法确认受理结果，则写入 `unknown/SYNC_OUTCOME_UNCONFIRMED`。如果更早的一次尝试仍可能已受理，本次失败也保留 `unknown/SYNC_OUTCOME_UNCONFIRMED`。已有的受理结果会保留。

关联轮次必须属于同一提交方和请求 ID。过期后标记发送，或更新已被较新尝试替代、与提交不匹配的记录，会返回 `409 SUBMISSION_ATTEMPT_MISMATCH`。Schedule 未能写入最终结果时，查询在登记后 5 分钟或标记发送后 1 分钟显示推断结果。未准备发送且之前没有待确认结果时显示 `failed/SCHEDULE_INTERRUPTED`，仍可能已受理时显示 `unknown/SYNC_OUTCOME_UNCONFIRMED`。在新尝试开始前，当前尝试仍可写入迟到的确认结果。

## 采集阶段耗时

`GET /internal/v1/sync/runs/{runId}/stage-stats` 使用 Sync 只读令牌。返回该轮所有作品已提交的操作与等待样本。缺令牌返回 401，轮次不存在返回 404，无样本返回 200 和 `{}`。每个键分别返回样本数、累计毫秒和最长单次毫秒；实际耗时为零仍有样本。

```json
{"assets":{"samples":2,"totalMs":2000,"maxMs":1000},"uploading":{"samples":2,"totalMs":400,"maxMs":200}}
```

六个操作项为 `checking`（检查）、`downloading`（源码或封面）、`assets`（单个素材）、`uploading`（写归档对象）、`publishing`（发布或重放）、`settle`（本地结算）。四个等待项为 `waitQueue`（作品队列交接）、`waitAssetQueue`（素材队列交接）、`waitGate`（等待请求放行）、`waitRetry`（请求或作品退避）。重试和备用源的多个请求仍属于一次素材处理；逐请求耗时和次数见 `request-stats`。并发样本分别累计，作品实际用时取其起止时间。

## 错误码

| HTTP | 稳定错误码 |
| --- | --- |
| 400 | `INVALID_ARGUMENT`、`INVALID_MARKER` |
| 401 | `UNAUTHENTICATED` |
| 403 | `PERMISSION_DENIED` |
| 404 | `COLLECTION_RUN_NOT_FOUND`、`ROUTE_NOT_FOUND` |
| 405 | `METHOD_NOT_ALLOWED` |
| 409 | `REQUEST_MISMATCH`、`RUN_ACTIVE`、`SUBMISSION_ATTEMPT_MISMATCH` |
| 415 | `UNSUPPORTED_MEDIA_TYPE` |
| 503 | `SYNC_UNAVAILABLE` |

## 作者与讨论采集结果

`GET /internal/v1/sync/runs/{runId}/results` 的每个作品可返回 `relatedCollection`。旧结果和无法确认公开的作品可省略该字段。Sync 核对归档回执后再采集讨论，附加请求使用同一个站点限速器。即使源码未变化，仍从第一页读取评论。Sync 从作品元数据的 `author.profile.images["90x90"]` 校验头像地址，同轮按用户 ID 合并下载。地址缺失、无效或下载失败时仍保存作者身份，不请求用户详情。

```json
{
  "relatedCollection": {
    "author": {"userId": 22, "avatar": "unavailable", "save": "saved"},
    "comments": {
      "roots": {"read": 40, "added": 40, "duplicate": 0, "skipped": 0},
      "complete": false,
      "failures": [{"stage": "roots_fetch", "reason": "http_403"}]
    }
  }
}
```

每轮每作品只请求公开一级评论，`limit=40`，先取 `offset=0`，原始页满 40 条才取 `offset=40`，不重试、不补抓、不请求回复。评论采集忽略 `author.image`，不请求评论者头像。作品作者头像仍按作品元数据单独采集。

跟踪清单可由外部定时任务每天调用一次 `rescratch-schedule -ids <清单路径> -request-id <清单标识-上海日期>`。每天使用新 `request-id`，同一天重试复用原编号。未变化的源码仍可复用，元数据和评论按新轮次读取。

`complete` 只描述本轮两页窗口的处理结果。分页失败保留已提交页，重跑遇到已存在记录计入 `duplicate`。附加采集失败不改变已确认的作品归档结果。按 `avatar`、`comments` 两类请求核对请求审计和耗时。报告不包含评论正文或原始响应。
