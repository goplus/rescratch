# Sync 私有任务接口

调度端向 Sync 提交作品 ID，使用返回的轮次编号查询每个作品的结果。Git Server 的 Web 管理接口通过同一组只读接口查运行情况。两端使用各自的令牌。

## 启动与提交

应用数据库迁移和服务授权后，在 Sync 的环境里设置 `RESCRATCH_SYNC_DATABASE_URL`（使用 `rescratch_sync` 数据库账号）、`RESCRATCH_STORAGE_TOKEN`（Git Server 给 Sync 的发布令牌）和 `RESCRATCH_SCHEDULE_TOKEN`（调度令牌）。令牌长度须在 16～4096 字节之间且不含空格、制表符、回车或换行；启用 Web 管理查询时，两边都要配置独立的 `RESCRATCH_SYNC_READ_TOKEN`，约束相同。真实上游请求使用固定 User-Agent `rescratch`。令牌仅从环境变量读取。

```sh
go run ./cmd/rescratch-sync-server -listen 127.0.0.1:8091 -git-url https://git.example.net
```

上例的 `-git-url` 使用部署处 Git Server 的私有 HTTPS 地址。Sync 监听回环 HTTP，远程部署由网关提供 TLS。离线联调可用 `-scratch-fixture-url` 指向受信的本机 HTTPS 测试源。默认 2 个采集工作线程共用每秒 1 个请求的限速器；真实批量验收按 [#4 的上游基线](https://github.com/goplus/rescratch/issues/4) 执行。

在调度端设置 `RESCRATCH_SCHEDULE_TOKEN` 后，从仓库根目录提交固定清单：

```sh
go run ./cmd/rescratch-schedule -sync-url http://127.0.0.1:8091 -request-id fixed-list-first-pass
```

默认使用 `config/m1-project-ids.txt` 并核对同目录的 SHA-256 清单和 1,000 条记录。小样本可用 `-ids testdata/project-ids.txt` 或其他每行一个正整数的文件，`-sha256-file` 可指定预期摘要。首次成功后输出轮次编号和结果路径。超时重试用原请求编号，发起新一轮用新编号。

## 请求与返回

请求使用 `Authorization: Bearer <token>`。令牌确定提交方身份。调度令牌可以读写任务，只读令牌只允许查询。

| 方法与路径 | 行为 |
| --- | --- |
| `POST /internal/v1/sync/runs` | 提交一批 ID。请求 JSON 为 `{"clientRequestId":"sample-1","source":"fixed-list","projectIds":[382035329]}`，文件来源可附 `configSha256`（原文件字节摘要）。 |
| `GET /internal/v1/sync/runs` | 按开始时间和轮次编号倒序分页。 |
| `GET /internal/v1/sync/runs/{runId}` | 返回状态、项目总数、各终态计数、最近阶段计数、控制事件及起止时间。直接提交的列表没有文件摘要，`configSha256` 为 `null`。 |
| `GET /internal/v1/sync/runs/{runId}/results` | 按作品 ID 升序分页，可按 `status` 筛选。每项包含当轮缺件、最近阶段、适用的错误码及已取得的固定发布回执。 |
| `GET /internal/v1/sync/runs/{runId}/request-stats` | 按实际上游请求汇总次数、错误、重试、流量及耗时；未观测到的分位数为 `null`。 |

`clientRequestId` 和 `source` 均必填。两者最长 128 字节，首尾须无空白，内容须无控制字符。

首次提交返回 `202` 和 `runId/status/projectCount/resultsPath`。同一提交方使用相同编号和同一组 ID 返回 `200` 和原轮次，排序及重试时的来源名称不影响匹配。批内重复、非正整数、空列表或超过 `-max-projects`（默认 1,000）均整批返回 `400 INVALID_ARGUMENT`。同号更换 ID 集合返回 `409 REQUEST_MISMATCH`，另一轮仍在运行时提交新编号返回 `409 RUN_ACTIVE`。

分页参数为 `limit`（1～200，默认 50）及上一页的 `nextMarker`。末页省略 `nextMarker`。任务尚未执行时 `phase` 为 `null`，当轮没有缺件时 `missingAssets` 为 `[]`，取得回执前省略 `receipt`。已结算的回执直接从 Sync 的结果表读取。

Sync 调用 Catalog 收到 401 时会重试。发布计划沿用原发布编号和请求内容，累计三次 401 后将该项目标记为 `failed` 并记录原因码。尚未生成发布计划时，认证重试以该项目第三次处理为上限。Catalog 返回 403 时直接记录拒绝结果。

单个作品的失败只影响该作品。归档暂时不可用时，无计划的任务延后重领，等待期间 `phase` 为 `null`，第三次仍失败时结算为 `failed/ARCHIVE_UNAVAILABLE`。已保存计划且发布结果未知时，到期使用原编号重放。回执与请求不符时记 `PUBLICATION_RECEIPT_MISMATCH`。补传对象返回 401 也计入发布计划的认证失败次数。没有发布计划且连续 10 分 45 秒没有进展的任务，领取次数未用尽时退回 `pending`，用尽时结算为 `failed/NO_PROGRESS` 并保留最近执行阶段。补传收到 `400 OBJECT_HASH_MISMATCH` 时仅终止当前作品。归档重试耗尽后，可按 `run_id` 和 `project_id` 查询 `sync.collection_run_results.last_failure_reason`，例如 `HTTP_503`、`TIMEOUT` 或 `INVALID_RESPONSE`。

上游连接断开、调用超时和 5xx 属于任务级临时故障：元数据、源码、缩略图和素材主备源任一处遇到时，该作品在重试预算内退回 `pending`，只有预算用尽才结算为 `failed`。此时 `error_code` 保留上游码（`UPSTREAM_NETWORK_ERROR` 或 `UPSTREAM_HTTP_<状态码>`），`last_failure_reason` 记去掉前缀的短码（`NETWORK_ERROR`、`HTTP_503`）。明确的结论仍按原规则结算：元数据 404 或非公开记 `inaccessible`，源码 403 记 `PROJECT_FILE_FORBIDDEN`，素材主源与备用源都确认缺件才记缺件。

## 错误码

| HTTP | 稳定错误码 |
| --- | --- |
| 400 | `INVALID_ARGUMENT`、`INVALID_MARKER` |
| 401 | `UNAUTHENTICATED` |
| 403 | `PERMISSION_DENIED` |
| 404 | `COLLECTION_RUN_NOT_FOUND`、`ROUTE_NOT_FOUND` |
| 405 | `METHOD_NOT_ALLOWED` |
| 409 | `REQUEST_MISMATCH`、`RUN_ACTIVE` |
| 415 | `UNSUPPORTED_MEDIA_TYPE` |
| 503 | `SYNC_UNAVAILABLE` |
