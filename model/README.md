# M1 Go 数据模型

本包将 [M1 模型设计](../docs/M1模型设计.md) 落为 Go 类型，并参考 [issue #14](https://github.com/goplus/rescratch/issues/14) 的最新讨论。它提供十四个持久化行模型、状态常量、控制事件和缺件快照类型，供采集、存储和消费模块后续使用。

| 文件 | 对应表 |
| --- | --- |
| `collection.go` | `collection_runs`、`collection_run_results`、`request_attempts` |
| `project.go` | `projects`、`crawl_state` |
| `object.go` | `blobs`、`assets` |
| `version.go` | `project_versions`、`project_version_assets`、`observations`、`version_history` |
| `history.go` | `project_attribute_history`、`project_metric_history`、`raw_metadata_snapshots` |

约定：

- `db` tag 标识设计文档中的列名，不绑定 ORM。模型不直接用作 HTTP 响应对象。
- PostgreSQL `bigint` 对应 `int64`，`integer` 对应 `int32`，UUID 使用 `github.com/google/uuid.UUID`。
- 时间使用 `time.Time` 并统一为 UTC；SQL NULL 使用指针，特别要区分互动指标的未知值和真实 0。
- JSONB 使用 `[]ControlEvent`、`[]MissingAsset`，由后续存储适配层负责 JSON 编解码；空数组应初始化为非 nil 切片。控制事件键沿用内部存储的 snake_case。
- 类型零值不会自动应用数据库默认值；调用方须显式设置状态、编码、时间等必填字段。
- 表关系通过 ID 表达，不嵌套整个关联对象。主键、唯一键、外键和状态转换由后续存储实现保证，当前结构体本身不执行校验。
- `project_token` 仅在采集器内存使用，持久化模型中不定义该字段。原始元数据入库前仍须脱敏，模型无法替代脱敏处理。

issue #14 已明确的口径：

- `AttemptCount` 记已开始的项目处理次数，首次领取后为 1；HTTP 重试另记 `RetryNumber`，首次请求为 0。
- `VerifiedModifiedAt` 在源码校验及版本入库成功后推进，素材缺失走单独补偿。
- 素材 Kodo key 为 `asset/<MD5前两位>/<MD5>`，不带扩展名；同 MD5 不同扩展名可以共享 blob，导出保留 `MD5Ext`。
- M1 不增加任务租约字段。Remix 来源允许未收录，因此仅保存外部 ID。
- `PreviousVersionID` 按已合并设计保留，表示切换前的源码内容，不是上一条历史事件 ID；历史按观察时间排序。

`BlobVerificationStatus` 明确为 `pending / verified / missing / bad_hash`，与全局素材状态及版本素材引用状态分开。状态常量只提供合法词汇，其转换规则在存储层实现。

本包暂不包含数据库迁移、数据库访问、Kodo SDK、调度器、API 或版本入库算法。

开发检查（Go 1.24+）：

```bash
go test ./...
go vet ./...
```

当前仅有类型定义，没有运行时业务逻辑，`go test` 用于验证编译。
