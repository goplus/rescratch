# Scheduler Executor Pull/Push API v1 设计

状态为设计提案，当前未实现。本文用于确定 Scheduler 与 Executor 的项目级交接契约，不属于已实现 API 清单。

## 目标

Scheduler 负责保存项目队列、分配 lease、接收执行结果、处理重试和 lease 过期。Executor 负责领取项目、执行处理和上报结果。Scheduler 不根据 Executor 的 CPU、内存或带宽快照做派发决策。

一个项目是一个处理单元。一次 Pull 可以返回多个项目，一个 Executor worker 处理一个项目。

## 认证和通用请求头

所有接口使用 Bearer 认证和 JSON。

```http
Authorization: Bearer <executor-token>
Content-Type: application/json
Accept: application/json
X-Executor-Session: <session-id>
X-Request-ID: <request-id>
Idempotency-Key: <idempotency-key>
```

`executor_id` 由 Scheduler 从 Bearer Token 得到，不接受请求体中的节点编号。`X-Executor-Session` 标识 Executor 进程代次，进程重启后生成新值。`X-Request-ID` 只用于日志关联。`Idempotency-Key` 用于重试同一个 HTTP 业务请求。

## Pull

### 路由

```http
POST /internal/v1/scheduler/executor/pull
```

### 请求

```json
{
  "max_items": 8,
  "wait_ms": 1000
}
```

| 字段 | 类型 | 必填 | 约束和含义 |
| --- | --- | --- | --- |
| `max_items` | integer | 是 | 取值 1 到 256，表示最多领取的项目数 |
| `wait_ms` | integer | 否 | 取值 0 到 5000。队列为空时最长等待时间 |

`max_items` 是上限。Scheduler 可以返回少于该数量的项目。

### 成功响应

```http
200 OK
Content-Type: application/json
```

```json
{
  "items": [
    {
      "item_id": "item-uuid-1",
      "project_id": 84001,
      "task_type": "scratch.project.archive.v1",
      "payload": {
        "version_key": "obs:12345"
      },
      "lease_id": "lease-uuid-1",
      "lease_expires_at": "2026-12-30T01:05:00Z"
    }
  ],
  "queue_depth": 1024,
  "next_poll_after_ms": 1000
}
```

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `items` | array | 本次领取的项目，数量为 0 到 `max_items` |
| `item_id` | string | 稳定的项目处理单元 ID |
| `project_id` | integer | Scratch 项目 ID |
| `task_type` | string | 任务类型 |
| `payload` | object | 任务类型对应的不可变参数 |
| `lease_id` | string | 本次领取产生的租约 ID |
| `lease_expires_at` | timestamp | Scheduler 服务端时间计算的租约过期时间 |
| `queue_depth` | integer | 响应生成时的队列深度，仅用于监控和日志 |
| `next_poll_after_ms` | integer | Scheduler 建议的下一次 Pull 延迟 |

`lease_expires_at` 是权威字段。Executor 不根据本地时间自行推算过期时间。

队列为空时仍返回 `200`，使用空数组表示没有可领取项目。

```json
{
  "items": [],
  "queue_depth": 0,
  "next_poll_after_ms": 1000
}
```

### Pull 事务

Scheduler 必须在一个数据库事务内完成以下操作。

1. 选择可领取项目
2. 使用 `FOR UPDATE SKIP LOCKED` 避免多个 Executor 领取同一项目
3. 为每个项目生成新的 `lease_id`
4. 写入 Executor 身份和 session
5. 写入 `lease_expires_at`
6. 把项目状态改为 `leased`
7. 保存 Pull 幂等结果
8. 提交事务
9. 返回项目

响应丢失时，Executor 使用同一个 `Idempotency-Key` 重试，Scheduler 返回同一批项目。

### Pull 幂等

Pull 幂等范围为：

```text
executor_id + session_id + Idempotency-Key
```

相同 Key 和相同请求体返回第一次的完整响应。相同 Key 搭配不同请求体返回 `IDEMPOTENCY_KEY_REUSED`。建议 Scheduler 至少保留 Pull 幂等记录 10 分钟。

## Push

### 路由

```http
POST /internal/v1/scheduler/executor/push
```

### 请求

```json
{
  "reports": [
    {
      "item_id": "item-uuid-1",
      "lease_id": "lease-uuid-1",
      "state": "succeeded",
      "result": {
        "outcome": "archived",
        "repo_id": "scratch-84001",
        "publication_id": "archive-item-uuid-1",
        "version_id": "sha256:abcdef...",
        "files_complete": true,
        "missing_assets": []
      },
      "actual_usage": {
        "http_requests": 12,
        "download_bytes": 1839200,
        "upload_bytes": 1758200,
        "worker_ms": 4800
      },
      "finished_at": "2026-12-30T01:04:12Z"
    }
  ]
}
```

`reports` 数量建议限制为 1 到 256。结果摘要建议限制为 64 KiB，单个 Push 请求建议限制为 1 MiB。

### 报告字段

| 字段 | 类型 | 必填 | 含义 |
| --- | --- | --- | --- |
| `item_id` | string | 是 | Pull 返回的项目 ID |
| `lease_id` | string | 是 | Pull 返回的租约 ID |
| `state` | string | 是 | 本次处理状态 |
| `result` | object | 成功时是 | Archive 结果摘要 |
| `actual_usage` | object | 否 | 实际资源用量 |
| `finished_at` | timestamp | 否 | Executor 完成时间，缺省时由 Scheduler 填充 |
| `error_code` | string | 失败时是 | 稳定错误码 |
| `error_message` | string | 否 | 脱敏错误说明 |
| `retry_at` | timestamp | 否 | 建议的最早重试时间 |

### Push 状态

#### `succeeded`

项目已经成功完成。`result` 必须包含 `outcome`。`outcome` 允许使用 `archived`、`unchanged` 或 `partial`。

```json
{
  "state": "succeeded",
  "result": {
    "outcome": "archived",
    "repo_id": "scratch-84001",
    "publication_id": "archive-item-uuid-1",
    "version_id": "sha256:abcdef...",
    "files_complete": true,
    "missing_assets": []
  }
}
```

#### `retryable_failed`

本次处理失败，但允许重新入队。

```json
{
  "state": "retryable_failed",
  "error_code": "SCRATCH_TIMEOUT",
  "error_message": "upstream request timed out",
  "retry_at": "2026-12-30T01:06:00Z"
}
```

Scheduler 必须限制 `retry_at` 的最大延迟，并可以使用自己的重试策略覆盖它。

#### `permanent_failed`

项目不再自动重试。

```json
{
  "state": "permanent_failed",
  "error_code": "INVALID_PROJECT_DATA",
  "error_message": "project JSON is invalid"
}
```

#### `cancelled`

项目已被取消或被新代次替代。

```json
{
  "state": "cancelled",
  "error_code": "PROJECT_SUPERSEDED"
}
```

### Archive 结果字段

| 字段 | 含义 |
| --- | --- |
| `repo_id` | Archive 项目仓库编号 |
| `publication_id` | Archive 发布操作的稳定幂等编号 |
| `version_id` | 归档源码版本的内容指纹 |
| `files_complete` | 源码和素材是否完整 |
| `missing_assets` | 尚未完成的素材清单 |

`publication_id` 必须在重试时保持不变。Archive 使用它识别重复发布并返回原始回执。

### Push 响应

```http
200 OK
```

```json
{
  "accepted": [
    {
      "item_id": "item-uuid-1",
      "state": "succeeded"
    }
  ],
  "duplicate": [],
  "rejected": []
}
```

一个 Push 请求中可以部分成功。请求结构合法时始终返回 `200`，逐项目结果放在 `accepted`、`duplicate` 和 `rejected` 中。

## Push 幂等

Push 使用两层幂等。

### 请求级幂等

```text
executor_id + session_id + Idempotency-Key
```

同一个 Key 重试时返回同一批响应。相同 Key 搭配不同请求体返回 `IDEMPOTENCY_KEY_REUSED`。

### 项目级幂等

Scheduler 还必须使用以下身份识别重复报告。

```text
item_id + lease_id + state
```

相同项目、相同 lease 和相同终态重复提交时返回 `duplicate`。同一个项目和 lease 已经保存了不同终态时返回 `REPORT_CONFLICT`。

## 状态流转

Scheduler 内部使用以下状态。

```text
queued
  | Pull
  v
leased
  | Push succeeded
  v
succeeded

leased
  | Push retryable_failed
  v
retry_wait
  | retry_at 到期
  v
queued

leased -> failed       Push permanent_failed
leased -> cancelled    Push cancelled
leased -> queued       lease 过期且仍可重试
leased -> failed       lease 过期且达到最大尝试次数
```

终态一旦写入，不允许其他报告覆盖。

## Lease 过期

Scheduler 使用数据库服务端时间判断：

```text
current_timestamp >= lease_expires_at
```

Lease 过期后：

1. 项目不再计入 `exec`
2. 当前 lease 标记为过期
3. 未达到最大尝试次数时进入 `retry_wait` 或 `queued`
4. 下一次 Pull 生成新的 `lease_id`
5. 旧 lease 的 Push 返回 `LEASE_EXPIRED`
6. 达到最大尝试次数后进入 `failed`

旧 Executor 的迟到报告不能覆盖新 lease。Archive 必须使用稳定的 `publication_id`，以保证重复处理安全。

第一版可以不支持 lease 续期。建议配置：

```text
lease_ttl > 单项目最大处理时间 + Push 重试时间
```

后续需要支持超大项目时，可以增加 `state=running` 的 Push，用于更新进度和续租。

## 资源用量

允许的用量字段如下。

```json
{
  "http_requests": 12,
  "download_bytes": 1839200,
  "upload_bytes": 1758200,
  "worker_ms": 4800
}
```

规则如下。

- 所有值必须是非负整数
- 缺少字段表示未知
- `0` 表示明确没有消耗
- 不允许使用 `null`
- 不允许添加未知资源字段

## 错误响应

```json
{
  "code": "LEASE_EXPIRED",
  "message": "the lease has expired",
  "requestId": "request-uuid",
  "retryable": false,
  "retryAfterMs": 0
}
```

| HTTP 状态 | 错误码 | 说明 |
| ---: | --- | --- |
| 400 | `INVALID_ARGUMENT` | JSON 或字段格式错误 |
| 400 | `INVALID_MAX_ITEMS` | `max_items` 超出范围 |
| 400 | `INVALID_WAIT_MS` | `wait_ms` 超出范围 |
| 400 | `INVALID_REPORT` | Push 结果格式错误 |
| 400 | `IDEMPOTENCY_KEY_REQUIRED` | 缺少幂等键 |
| 401 | `UNAUTHENTICATED` | Token 缺失或无效 |
| 403 | `PERMISSION_DENIED` | Executor 无权访问 |
| 405 | `METHOD_NOT_ALLOWED` | HTTP 方法错误 |
| 409 | `IDEMPOTENCY_KEY_REUSED` | 同一 Key 对应不同请求体 |
| 409 | `REPORT_CONFLICT` | 同一项目已有不同终态 |
| 409 | `SESSION_MISMATCH` | session 与 lease 不匹配 |
| 413 | `REQUEST_TOO_LARGE` | 请求体超出限制 |
| 429 | `RATE_LIMITED` | Scheduler API 自身限流 |
| 503 | `SCHEDULER_UNAVAILABLE` | Scheduler 数据库或服务不可用 |

### Push 逐项目错误码

| 错误码 | 说明 |
| --- | --- |
| `ITEM_NOT_FOUND` | 项目不存在 |
| `LEASE_NOT_FOUND` | lease 不存在 |
| `LEASE_EXPIRED` | lease 已过期 |
| `LEASE_MISMATCH` | lease 不属于该项目 |
| `SESSION_MISMATCH` | Push session 与领取 session 不一致 |
| `TASK_ALREADY_TERMINAL` | 项目已经进入其他终态 |
| `REPORT_CONFLICT` | 重复项目产生不同结果 |
| `INVALID_RESULT` | 成功结果缺少必要字段 |
| `MAX_ATTEMPTS_EXCEEDED` | 超过最大重试次数 |
| `RESULT_TOO_LARGE` | 结果摘要超出大小限制 |

## 第一版最小字段

### Pull 请求

```text
max_items
wait_ms
Idempotency-Key
X-Executor-Session
```

### Pull 项目

```text
item_id
project_id
task_type
payload
lease_id
lease_expires_at
```

### Push 报告

```text
item_id
lease_id
state
result
actual_usage
finished_at
```

`task_id` 和 `attempt_id` 可以继续存在于 Scheduler 内部数据库，用于兼容现有调度实现和事件系统。Executor API 不暴露这两个内部概念。
