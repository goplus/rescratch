# Discover 模块设计

## 1. 目标与职责边界

Discover 为 Rescratch 提供可持久交接的 Scratch 作品候选。空镜像也能启动，操作者无需预填作品 ID 或猜测可访问的 ID 区间。当前设计采用单机单进程、共享 PostgreSQL，进程内调用是首版交接方式。

| 模块 | 职责 | 完成条件 |
| --- | --- | --- |
| Discover | 按计划从 Scratch 上游分页读取列表，解析作品 ID，维护来源进度，提交候选 | Scheduler 确认候选及相应进度已提交 |
| Scheduler | 触发发现计划，提供共享请求预算，根据队列容量控制派发，幂等持久化候选任务 | 事务提交后向 Discover 回执，任务可供 Sync 领取 |
| Sync | 按 ID 确认作品当前是否可访问，获取项目文件和素材，向 data_calc 交付采集结果 | 收到观察处理回执后，由 Scheduler 确认作品任务终态 |
| data_calc | 提交观察、版本和作品任务终态 | 数据库事务成功 |

候选只表示某个来源返回了这个作品 ID。作品是否可访问、是否有新版本和素材是否完整，由采集链路确认。Rescratch 的 `GET /api/v1/projects` 可用于选择已收录作品做复查。空镜像的发现候选来自 Scratch 上游。#12 中负责实际抓取的旧模块在本文称为 Sync。 [技术设计 #2](https://github.com/goplus/rescratch/issues/2) · [协作设计 #12](https://github.com/goplus/rescratch/issues/12)

```mermaid
sequenceDiagram
    participant D as Discover
    participant U as Scratch 列表
    participant Q as Scheduler
    participant W as Sync
    D->>U: 通过共享请求入口读取一页
    U-->>D: 上游列表与分页信息
    D->>Q: 提交候选 ID 和下一页位置
    Q-->>D: 候选任务与进度提交回执
    W->>Q: 领取作品任务
    Q-->>W: 作品 ID
    W->>U: 按 ID 检查元数据并按需抓取
```

## 2. 两条发现计划

| 计划 | 上游输入 | 下一轮从哪里开始 | 本轮如何结束 |
| --- | --- | --- | --- |
| `backfill` 历史回填 | 可分页的 Scratch 上游列表。具体端点和排序待选定 | 同一数据源与查询配置下，从上次已确认的 `next_position` 继续 | 达到本轮页数预算时保留进度；上游明确到尾时持久化 `exhausted` 并暂停计划，等待显式重开或更换来源 |
| `recent` 近期发现 | Scratch 项目搜索 `GET /search/projects?mode=recent`，读取配置指定的前几页 | 每个新轮次从首屏开始；同一轮中断后从该轮已确认的位置恢复 | 达到页数预算或读到上游列表尾部；下一次定时轮询仍从首屏开始 |

历史回填的进度是**当前查询的翻页位置**。若试点也用 Scratch 搜索和 `offset` 做回填，两条计划可以独立推进。搜索结果重排时，某些旧条目可能越过已读位置，recent 首屏只能补它读到的候选。需要证明连续 ID 区间覆盖时，再用独立的逐 ID 扫描。 [技术设计 #2 §4 与附录 A](https://github.com/goplus/rescratch/issues/2)

Scheduler 按两条计划各自的周期触发。同一个计划同时只推进一个轮次，遇到中断沿用原 `run_id`。两路可以独立运行，共享 Scratch 请求预算和队列容量。

每次定时触发前，Scheduler 检查该回填计划的持久化进度。`exhausted=true` 时跳过触发，不创建轮次、不请求该来源。进程重启后沿用该状态。显式重开会为当前来源重置分页进度；更换来源后，从新来源的首页建立进度。`recent` 继续按自己的周期运行。

## 3. 输入与状态字段

### 3.1 发现计划

字段为逻辑契约。首版可由进程配置提供，实际配置值由联调确定。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `plan_id` | string，必填 | 稳定计划标识，关联轮次和回填进度 |
| `kind` | enum，必填 | `backfill` 或 `recent` |
| `source` | string，必填 | 列表来源标识。recent 使用 `scratch_search_recent` |
| `query` | object，必填 | 该来源的查询条件和排序参数。recent 固定 `mode=recent`，其余参数按来源约定 |
| `interval` | duration，必填 | 两次定时触发之间的周期 |
| `page_size` | 正整数，必填 | 每次向上游请求的最大条目数，取值符合来源限制 |
| `max_pages_per_run` | 正整数，必填 | 每轮最多提交的页数。两条计划可分别设置 |

共享限速、退避和队列容量由 Scheduler 配置，Discover 复用现有请求入口。收到 `429` 时按入口策略退避；队列达到容量时暂停请求下一页。

### 3.2 轮次和进度

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `run_id` | UUID，必填 | 一次执行的标识，恢复同一次执行时沿用 |
| `plan_id` | string，必填 | 指向发现计划 |
| `query_key` | string，必填 | 标识来源、查询条件和排序等影响分页位置的配置。配置变化时开启新的进度 |
| `next_position` | string 或 null | 下一次要读取的位置。保留上游的 offset 或游标；`null` 表示尚未开始 |
| `pages_committed` | 非负整数 | 本轮已持久接收的上游页数 |
| `status` | enum | `running`、`waiting_retry` 或 `completed` |
| `exhausted` | boolean | 来源已确认到尾时为真。对 backfill 跨轮保留并阻止后续定时触发，对 recent 仅表示本轮结果 |
| `started_at`、`finished_at` | UTC 时间 | 轮次开始时间及结束时间，未结束时 `finished_at` 为空 |

历史回填按 `(plan_id, query_key)` 保存 `next_position` 和 `exhausted`；recent 只在当前 `run_id` 内保存分页位置。走 offset 的来源按该接口的分页规则推进位置，不能按去重后保留下来的候选数量计算。

## 4. 输出与 Scheduler 接口

### 4.1 批次请求

进程内逻辑接口为 `CommitDiscoveryPage(page) -> acknowledgement`。Discover 从完整、可解析的上游响应中提取合法的正整数作品 ID，批内去重。每批对应一页；一页无合法候选时也可提交空数组和进度。整页超时、请求失败或响应无法解析时，记录失败并保留原位置。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `run_id` | UUID，必填 | 当前发现轮次 |
| `source` | string，必填 | 候选来源，须与轮次配置一致 |
| `position` | string 或 null | 读出本页时的位置，首页可为空 |
| `next_position` | string 或 null | 本页提交后的位置。来源明确到尾时可为空，由 `exhausted` 区分 |
| `exhausted` | boolean，必填 | 上游已确认到尾 |
| `detected_at` | UTC 时间，必填 | Discover 成功读到这批候选的时间，上游分享时间单独处理 |
| `project_ids` | 正整数数组，必填 | 批内去重后的 Scratch 项目 ID |

Scheduler 以 `(run_id, project_id)` 持久化作品任务，每条任务携带 `source` 和 `detected_at`。同轮重复入队保留原任务及其状态。跨计划或跨轮次可以再次遇到同一 ID，首版允许另建检查任务，共用 Scheduler 的派发和请求预算。候选只携带任务必需的标识和来源信息。

### 4.2 回执与恢复

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `run_id` | UUID | 已持久化的轮次 |
| `position` | string 或 null | 已接受的页位置 |
| `next_position` | string 或 null | 提交后可继续读取的位置 |
| `exhausted` | boolean | 提交后记录的到尾状态 |

1. Scheduler 在一个短事务中按持久进度校验本页位置，写入候选任务和页提交记录，推进轮次进度；历史回填同时更新长期进度。提交后才回执。上游 HTTP 请求在事务外完成。
2. 已提交的 `(run_id, position)` 再次到达时，返回原回执，保留原候选和进度。其他过期或越位请求应拒绝，调用方重新读取已保存的位置。
3. 提交前中断时，恢复后重读未确认的页。提交后回执丢失时，恢复可直接沿持久进度前进，也可重放原批次取得回执。
4. 单页请求失败时进入退避，尚未提交的页继续从原位置重试。轮次达到页数预算即可结束，已派发的 Sync 任务随后独立完成。

## 5. 后续接口与扩展

### 5.1 独立部署时的候选分页

若 Scheduler 改为主动拉取，Discover 可将已持久化的候选暴露为内部接口 `GET /discovery/runs/{run_id}/candidates?cursor=…&limit=50`。响应包含 `projectIds`、可选的 `nextCursor` 和 `runStatus`。上游来源由轮次确定，若每条候选使用独立的发现时间，拉取接口也需随候选返回该时间。

`cursor` 是该轮候选已发布到的位置，按持久发布顺序推进。省略或传空从头读。空页保留原游标，只有同一快照下读到空页且轮次已完成，才结束拉取。Scheduler 将入队和游标更新放进同一事务，允许重复拉取。该游标独立于 Scratch 上游分页位置。

### 5.2 区间覆盖与其他来源

需要验证连续覆盖时，从 Scratch 列表选择已知 ID 作为锚点，自动生成有界区间。有效 `200` 形成候选，`404` 记为本轮已查但未命中，超时和临时异常保留为待补扫缺口。候选和扫描记录提交后才确认覆盖；后续可对旧区间做晚分享复扫。区间探测取得的有效元数据可在同进程即时交给 Sync，重启或等待过久则由 Sync 重新请求，临时 token 仅保存在内存。

Explore、作者、工作室和 Remix 列表可使用同一候选交接契约，各自维护来源进度。 [技术设计 #2 §4 与附录 A](https://github.com/goplus/rescratch/issues/2)

## 6. 验收

| 验收项 | 可核对的结果 |
| --- | --- |
| 空镜像启动 | 两路都能从配置的上游输入提取 ID，无需预置作品 |
| 跨轮调度 | 回填达到页数预算后，新轮从持久位置继续；recent 新轮重新读首屏，同轮恢复沿用已提交进度 |
| 回填到尾 | 提交尾页后再次触发定时任务，并在重启后重复验证。Scheduler 跳过回填且不请求该来源，recent 正常轮询。显式重开或更换来源后才创建新的回填轮次 |
| 合法性与去重 | 非法 ID 不入队，同轮重复 ID 或重放已提交页只保留一条作品任务 |
| 异常与恢复 | 分别模拟请求失败、提交前中断、提交后回执丢失，确认不会越过未提交的位置或重复推进 |
| 预算和背压 | 两条计划与 Sync 共用请求预算，队列积压时 Discover 暂停推进 |
| 观测 | 每轮能报告已读页数、合法候选数、实际入队数、重复数和失败数；Sync 的终态单独统计 |

实施前需确认历史回填的上游端点及分页语义，并为两条计划配置周期、页数预算和共享请求限制。
