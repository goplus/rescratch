# Scheduler Executor Pull

Executor 按本机空闲资源申请任务。Core 在一次 PostgreSQL 操作中选出可执行的任务，从 `queued` 直接更新为 `leased`，逐项生成独立租约并绑定执行器和会话。执行器无需注册、心跳或提供回调地址。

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
    "dispatch_id": "dispatch-uuid-1",
    "attempt_id": "attempt-uuid-1",
    "project_id": 84001,
    "task_type": "scratch.project.archive.v1",
    "payload": {"version_key":"obs:12345"},
    "lease_id": "lease-uuid-1",
    "lease_expires_at": "2026-12-30T01:05:00Z"
  }],
  "queue_depth": 0,
  "next_poll_after_ms": 0
}
```

`item_id` 是任务编号，`dispatch_id` 与 `attempt_id` 分别标识本次派发和执行尝试，均由 Core 生成。若有任务截止时间或恢复断点，还会返回 `deadline`、`checkpoint` 和 `checkpoint_version`。 `queue_depth` 是当前进程按提交和领取数量估算的积压。重启、并发领取和未来到期任务会影响估算，返回 0 也应按空闲容量继续 Pull。

同一 Core 进程按执行器、会话和 `Idempotency-Key` 缓存完整响应 10 分钟，包括空响应。同键同体返回原响应，异体返回 `409 IDEMPOTENCY_KEY_REUSED`。响应丢失时用原键和原请求体重试。重启或缓存过期后，相同请求可能领到新任务。原租约仍有效，若没有执行器收到该批任务，超时后按尝试上限重新排队或终结。

## Push

```http
POST /internal/v1/scheduler/executor/push
Authorization: Bearer <executor-token>
X-Executor-Session: <session-id>
Idempotency-Key: <push-request-id>
```

```json
{"reports":[{"item_id":"item-uuid-1","lease_id":"lease-uuid-1","state":"succeeded","result_ref":"batch/42"}]}
```

`result_ref` 是 Executor 保存的逐项结果引用，Core 在终态事件和任务查询中返回给 Discovery。

请求一次提交 1 到 256 条结果。每条结果使用 `item_id + lease_id` 校验当前租约。终态结果写入任务行。同一进程的请求级幂等缓存保留 10 分钟，窗口内重复请求返回首次响应，同一租约重复上报相同原始终态归入 `duplicate`。不同终态归入 `rejected` 并返回 `REPORT_CONFLICT`，包括可重试失败与永久失败互换。首次结算结果保留。租约或归属不匹配返回 `LEASE_MISMATCH`，超时返回 `LEASE_EXPIRED`。可重试失败与租约超时共享尝试次数上限。最后一次可重试失败仍确认接收报告，任务转为 failed，错误码为 `MAX_ATTEMPTS_EXCEEDED`。

## Discovery 批量交接

Discovery 使用站点令牌调用以下三个接口。每个接口只访问当前令牌绑定的提交方任务。

### 批量提交

```http
POST /internal/v1/scheduler/tasks:batchSubmit
Authorization: Bearer <site-token>
Content-Type: application/json
```

```json
{"group":"scratch-discovery","admission":"prefix","task_type":"scratch.project.metadata.v1","items":[{"work_key":"project:42","payload":{"project_id":42},"expected_value":1,"eligible_at":"2026-12-30T00:00:00Z","submitted_at":"2026-12-31T10:00:00Z"}]}
```

每批 1 到 2000 项，同批重复 `work_key` 整批拒绝。示例时间仅供展示，`eligible_at` 表示计划时间，`submitted_at` 表示首次提交时间，允许最多快于数据库一分钟。重发必须原样保留两者。旧客户端缺省时按 `eligible_at` 判断重放窗口。作品采集使用正整数 `payload.project_id`。

- 首扫和复扫使用 `admission=prefix`。按请求顺序返回 `items`，`accepted_count` 只计连续的 `accepted` 和 `reused`。第一项未受理后，其余项返回 `not_attempted`，不入队。
- 独立复访使用 `independent`（默认）。逐项判断，`accepted_count` 为受理和复用的总数。
- 先按提交方和工作键查重。同键同输入返回 `reused` 和原任务编号，输入摘要不同返回 `INPUT_CONFLICT`。同一提交方、采集类型和作品跨组互斥直到 ACK，其他键返回 `IN_FLIGHT`，可稍后重试。
- 组容量不足返回 `QUEUE_FULL`，已存在的工作键仍可复用。响应的 `remaining_capacity` 为该批受理后的剩余容量，未限制时为 `null`。单项拒绝返回 `rejected` 和原因，整批 HTTP 200。

单作品元数据任务只下发 `{"project_id":42}`。执行器在 `facts` 返回 `version`、`count`、`outcome` 和可用的 `observed_at`。只有 `saved` 和 `inaccessible` 能确认可见性，`unknown` 和 `save_failed` 交由 Discovery 重试。缺少变化样本时不推断增量为零。

### 拉取终态结果

```http
POST /internal/v1/scheduler/results:pull
Authorization: Bearer <site-token>
Content-Type: application/json
```

```json
{"limit":1000}
```

每次最多拉取 1000 条。Core 只返回当前提交方尚未确认的 `succeeded`、`failed`、`cancelled` 和 `expired` 任务，结果放在 `items` 中。结果来自 `scheduler.tasks`，Core 重启不会丢失未确认结果。拉取只读。每个提交方的站点在内存中记录本轮时间上界及最后一项的终态时间和 ID。读完本轮后从头读取，持续新增的结果不会阻塞重投。重启后从头读取未确认项，调用方应按任务身份去重。

### 确认结果

```http
POST /internal/v1/scheduler/results:ack
Authorization: Bearer <site-token>
Content-Type: application/json
```

```json
{"task_ids":["task-uuid-1","task-uuid-2"]}
```

每次最多确认 1000 个任务。确认时在原任务行清除参数、结果和检查点，释放作品占用。重复确认返回 `already_acked`，非终态返回 `NOT_TERMINAL`，不存在或不属于当前提交方的任务返回 `NOT_FOUND`。Discovery 应先在本地事务保存结果，再调用 ACK。ACK 请求失败时保留本地待确认记录并重试。

确认凭据至少保留 24 小时。保留期间重发原提交返回 `already_acked` 和原任务编号，不计入受理数。Core 在确认时间与 `eligible_at` 两者均超过 24 小时后分批清理。查不到原单且 `submitted_at` 超过 24 小时的批量提交返回 `REPLAY_EXPIRED`，需要对账。不能通过刷新时间重提旧键，也不能把 `NOT_FOUND` 当成已确认。

## 按需领取与长轮询

Core 只选取已到 `eligible_at` 和重试时间、尚未过期的排队任务。按 `COALESCE(due_at, eligible_at)`、创建时间和任务 ID 排序，用 `FOR UPDATE SKIP LOCKED` 跳过其他请求锁定的行。返回数量可能少于 `max_items`。空队列等待期间释放数据库连接。新任务提交或租约回收时唤醒等待者，满批时继续唤醒下一位。空闲请求共用 200 毫秒的定时唤醒，以发现未来到期的任务。

## 上线切换

1. 先确认 Executor 已支持主动调用这两个接口。旧版只接收派发的 Executor 无法接单。停止旧链路新增任务，用旧版 Core 完成在途任务和未知派发的对账。
2. 在新库按顺序应用到 `999_scheduler_compact.sql`。该脚本删除旧调度表，仅用于新库。未领取的尝试没有节点和租约截止时间。历史主动派发不会因租约到期而自动重派。
3. 删除命令行的 `-executor-url` 和 `-executor-token`、YAML 中的 `executors[].endpoint` 和 `ready_queue`。每个执行器配置稳定的 `id` 和独立的 `token_env`，令牌长度为 16 到 4096 字节，不含空白且不能与站点令牌重复。跨机调用通过受保护的反向代理接入 Core 的回环端口。
4. 启动新版 Core 和 Pull 客户端。执行器按空闲容量领取，必须能处理共享队列内的所有任务类型。

租期从领取事务开始计算，常驻服务使用 30 分钟。Core 每秒将排队期间过期的任务转为 expired，并检查已领取的过期租约，未达到 `MaxAttempts` 时重新排队，达到上限时写入 `failed` 终态和 `LEASE_EXPIRED` 错误。执行器应在租约到期前停止处理，过期后提交的结果无法结算。
