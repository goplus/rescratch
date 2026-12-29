# Executor 私有接口

执行器接口只允许内网访问，所有请求使用 `Authorization: Bearer <token>`。调度令牌可以派发、查询、读取心跳、领取报告和确认报告。只读令牌仅可查询派发与结果。

## 任务派发

`POST /internal/v1/executor/dispatch` 接受一次任务。请求体使用 Scheduler 的 `Dispatch` 契约，`dispatch_id`、`task_id`、`attempt_id`、`lease_id` 和 `session_id` 必须保持稳定。重复派发返回已持久化的执行记录，不会重复调用 Handler。请求返回 `200` 表示重投命中已有记录，返回 `202` 表示本次已受理。

## 查询与结果

- `GET /internal/v1/executor/dispatch/{dispatch_id}` 查询受理记录。
- `GET /internal/v1/executor/results/{result_ref}` 查询终态摘要。
- `GET /internal/v1/executor/results/{result_ref}?limit=100&cursor=...` 分页读取发现侧逐项结果。

### 一张任务包含多个业务项

Core 仍只派发一张任务。Discovery 决定成员，Executor 在同一个执行位上逐项执行、保存结果。素材检查和传输使用节点共享的素材位。

| 操作 | 派发参数 | 结果页 |
| --- | --- | --- |
| 首扫、复扫、复访 | 连续 `Range` 或升序去重的 `ProjectIDs`，复访补存单独提交 | `Items` 按 `ProjectID` 对应原单 |
| 评论、归档、修复批次 | `Batch` 数组，每项包含唯一的 `Key` 和 `Comments`、`Archive`、`Asset` 之一 | `Results` 每项返回原 `Key`、`ProjectID` 和 `Result` 或 `ErrorCode` |
| 原有单项评论、归档、修复 | 原单项参数 | `Collection` |

同一批次只能包含同类操作。评论最多 2,000 页，同一作品只交当前一页，每页 40 条。归档最多 512 个作品，每个作品只交一个版本。修复最多 256 项，作品素材按文件名去重，头像按用户去重，两者分批。一个作品的不同素材用不同的 `Key` 保存。

结果页版本为 1。客户端原样传回 `NextCursor`，读到空值为止。Discovery 核对任务、成员、作品和结果总数，拒绝重复项、缺项和游标循环。可选的 `Usage` 记录单项请求数、上下行字节、工作与执行毫秒数，用于估算下次成本。Core 只结算整张任务的实际消耗。

每个成员完成后独立持久化。重启沿用原任务的检查点和输入摘要，跳过已完成成员。评论已冻结或归档发布待确认时，先继续其他成员，重试时用原身份确认。上游要求暂停或任务被取消时立即停止。跨节点恢复要求新节点能读取原执行库的检查点和结果。

## 执行历史

执行历史由 Executor 直接从 `sync.collection_runs`、`sync.collection_run_results` 和
`sync.request_attempts` 读取。调度令牌和只读令牌都可以执行 GET，只有调度令牌可以访问调度控制接口。

- `GET /internal/v1/executor/history/runs` 返回采集轮次列表。支持 `limit` 和不透明 `marker`。
- `GET /internal/v1/executor/history/runs/{run_id}` 返回轮次摘要。
- `GET /internal/v1/executor/history/runs/{run_id}/results` 返回该轮逐项结果。支持 `status`、`limit` 和 `marker`。
- `GET /internal/v1/executor/history/runs/{run_id}/request-stats` 返回按接口类型聚合的请求次数、状态码、耗时分位数、响应字节和重试次数。
- `GET /internal/v1/executor/history/runs/{run_id}/stage-stats` 返回阶段样本数、总耗时和最大耗时。
- `GET /internal/v1/executor/history/collection-results` 返回指定时间窗口内的终态作品结果。支持 `from`、`to`、`status`、`limit` 和 `marker`。

`run_id` 必须是规范的小写 UUID。`limit` 范围为 1 到 200，默认 50。marker 是服务端生成的不透明值，必须原样回传并与原查询条件一致。非法参数和非法 marker 返回 `400`，不存在的轮次返回 `404 COLLECTION_RUN_NOT_FOUND`，存储不可用返回 `503 EXECUTOR_STORE_UNAVAILABLE`。所有错误响应都包含 `code`、`message` 和 `requestId`。

批量归档或评论有成员等待发布确认时，Executor 在失败报告中返回本次尝试的 `partial/` 结果引用。Core 仍按原任务重试。重试耗尽后，Discovery 分页读取已完成成员和本次未确认的成员，只补偿失败项。后续尝试不会改写旧引用的结果。

## 对账控制

- `GET /internal/v1/executor/heartbeat` 返回节点容量、实时用量、执行位和采样窗口。
- `GET /internal/v1/executor/reports` 返回已持久化但尚未确认的最新进度或终态报告。常驻节点每分钟更新运行中报告，Core 收到有效进度后续租。初始租约限制受理和重启恢复，运行中仍受节点锁、任务截止时间和单作品预算约束。失联后 Core 必须先对账才能重新派发。
- `POST /internal/v1/executor/reports/confirm` 按 `{"dispatch_id":"…","sequence":3}` 确认一条报告，重复确认不会重复结算。Core 明确拒绝无效或过期报告时附加 `"quarantine":true`，保留原文并标记为 `quarantined`，不作为结算成功。旧序号返回 409，不能覆盖新进度。
- 每次读取最多领取 128 条到期报告。未确认报告按 1、2、4、8、16、30 秒分别退避，之后每次等待 30 秒。新序号立即可读。隔离告警按节点、派发编号和序号核对，确认可重放后再将该序号改回 `pending` 并清空 `report_retry_at`、重置 `report_failures`。
- `POST /internal/v1/executor/fence` 封存确认未受理的派发编号。该操作只用于 Core 对账，执行器只能在同一 `dispatch_id` 尚未建立运行记录时写入拒单占位。

执行器的详细结果、收益计算和下一项任务由 Discovery 负责。执行器只报告执行事实、引用、实际耗时和累计资源用量。
