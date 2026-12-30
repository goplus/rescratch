# Scheduler Executor Pull

Scheduler Core 提供项目级任务领取接口。任务在进入内存 Ready Queue 前已经完成调度排序和资源预留。Pull 请求从内存队列领取后，会在数据库事务内把任务从 `ready` 转为 `leased`，并核对预留时绑定的执行器和会话。

## 请求

```http
POST /internal/v1/scheduler/executor/pull
Authorization: Bearer <executor-token>
X-Executor-Session: <session-id>
Idempotency-Key: <pull-request-id>
Content-Type: application/json
```

```json
{"max_items":32,"wait_ms":1000}
```

`max_items` 必须在 1 到 256 之间，`wait_ms` 必须在 0 到 5000 之间。执行器身份由 Bearer 令牌绑定，不能放在请求体中。

## 响应

```json
{
  "items": [{
    "item_id": "item-uuid-1",
    "project_id": 84001,
    "task_type": "scratch.project.archive.v1",
    "payload": {"version_key":"obs:12345"},
    "lease_id": "lease-uuid-1",
    "lease_expires_at": "2026-12-30T01:05:00Z"
  }],
  "queue_depth": 1024,
  "next_poll_after_ms": 200
}
```

相同执行器、会话和 `Idempotency-Key` 的请求会返回第一次的完整响应。相同 Key 使用不同请求体返回 `409 IDEMPOTENCY_KEY_REUSED`。幂等记录只在当前进程内保留 10 分钟，Core 重启后仅恢复数据库中仍为 `ready` 的任务，已经领取为 `leased` 的任务由租约恢复流程处理。

## Push

```http
POST /internal/v1/scheduler/executor/push
Authorization: Bearer <executor-token>
X-Executor-Session: <session-id>
Idempotency-Key: <push-request-id>
```

请求一次提交 1 到 256 条结果。每条结果使用 `item_id + lease_id` 校验当前租约。终态结果会释放对应的资源预留并更新任务状态。重复的请求级幂等键返回首次响应，单条结果已结算时归入 `duplicate`，租约不匹配或已过期时归入 `rejected`。

## Ready Queue 填充

Core 可以通过 `ready_queue` 配置启用后台预调度。队列低于 `low_watermark` 时，Core 按现有公平调度和资源预留规则批量填充到 `target_watermark`，同时受 `batch_size` 和 `max_size` 限制。Executor Pull 不重新排序，队列顺序就是 Core 已经完成的调度顺序。
