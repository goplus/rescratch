# Discover 模块设计

## M1 · 固定样本检查与 Sync 交接

M1 采用单机单进程。Discover 的运行入口读取固定的 1,000 个样本 ID，初始化本轮检查，按批领取项目并检查 Scratch 元数据。Sync 接收需要同步项目内容或补齐素材的 ID。Scheduler、`recent` 和 `backfill` 留到后续阶段。

Discover 与 Sync 通过进程内批次交接。Sync 使用现有客户端直接写 Kodo 和 PostgreSQL，负责从下载、校验到提交逐项目终态的完整流程。技术设计 #2 中的入库职责在 M1 由进程内逐项提交函数承担。 [技术设计 #2 §3](https://github.com/goplus/rescratch/issues/2)

### 运行记录与作品任务

| 表 | 每轮写入 | 关键字段 |
| --- | --- | --- |
| `collection_runs` | 一条运行记录 | `run_id`、`config_path`（样本清单路径或逻辑名称）、`config_sha256`（样本清单原始字节的 SHA-256）、`configured_project_count=1000`、`status=running`、`started_at`、`requested_rps`、`worker_count`、`control_events`、`throttle_count`、`pause_count` |
| `collection_run_results` | 每个样本 ID 一条，共 1,000 条 | 主键 `(run_id, project_id)`，初始 `status=pending`。处理时填写 `started_at`，终态填写 `finished_at` 及适用的观察、版本、缺件或错误字段 |
| `crawl_state` | 读取作品的同步基线 | `verified_modified_at` 对应已成功保存的项目文件，按项目查询 |

M1 用进程内定时器每小时触发同一个 Discover 运行入口。进程内已有活动轮次时跳过本次触发并记录原因。新建轮次前校验清单原始字节的 SHA-256，确认恰好有 1,000 个不重复的正整数 ID 且均可存为 `bigint`。用一个事务写运行记录和 1,000 条结果行。PR #10 的部分唯一索引限制同时只有一个 `running` 轮次。 [PR #10 模型 §4–5、§7](https://github.com/goplus/rescratch/pull/10/changes)

### 检查、交接与结果

Discover 在有处理容量时，将一批 `pending` 行原子更新为 `collecting`，经共享限速入口逐项读取元数据。仅需结算的项目由 Discover 在进程内调用逐项提交函数；需下载或补件的项目由 Sync 准备对象后调用同一个函数。

| 元数据检查结果 | 本轮处理 |
| --- | --- |
| 有效响应，项目文件尚无可用版本，或 `history.modified` 与 `verified_modified_at` 不同或任一为空 | 加入 Sync 批次，由 Sync 获取并核验项目文件 |
| 时间相同且已有可复用版本，素材有缺口或缩略图待获取 | 加入 Sync 批次，复用源码并补当前缺项 |
| 时间相同且已有完整可复用版本，缩略图也可复用 | 复用版本并提交本轮观察和互动指标，记 `complete` |
| Scratch 元数据返回 `404` 或匹配 ID 的响应明确给出 `public=false` | 记 `inaccessible`，本轮样本仍计入 1,000 条 |
| 超时、`429`、`5xx`、无效响应或无法确认公开性 | 沿用共享请求重试策略，耗尽后记 `failed` 并保存 `error_code` |

Discover 首次检查和 Sync 每次刷新共用同一判定。只有公开元数据接口返回 `200`、响应 ID 与请求一致且 `public` 为布尔值 `true`，才允许继续采集。明确非公开或无法确认时停止源码、素材和缩略图请求，保留已同步水位。已有归档的 `inaccessible` 项按 `gone` 提交观察；无法确认公开性记 `failed`，建议原因码为 `PUBLIC_STATUS_UNCONFIRMED`，已有归档按 `error` 提交观察。首次未收录的作品只记请求与本轮结果。 [技术设计 #2 §4.2](https://github.com/goplus/rescratch/issues/2) · [PR #10 模型 §5、§18](https://github.com/goplus/rescratch/pull/10/changes)

### 调用接口和顺序

| 调用方 | 接口 | 何时调用及读取内容 |
| --- | --- | --- |
| Discover | 本地清单读取与 PostgreSQL 运行入口 | 启动时读固定样本并初始化；续跑时从同一 `run_id` 的结果行领取 |
| Discover | PostgreSQL 查询 `projects`、`crawl_state`、`project_versions` | 按本批 ID 读取当前版本、已同步的 `verified_modified_at` 和完整性，缺失记录按首次采集处理 |
| Discover | `GET https://api.scratch.mit.edu/projects/{id}` | 每项调用一次元数据检查，重试另计。验证响应中的项目 ID，提取 `history.modified`、属性和互动指标，必要时在内存保留 `project_token` |
| Discover | 进程内 Sync 工作队列或 PostgreSQL 逐项提交 | 提交待同步 ID。未变、版本完整且缩略图可复用的作品直接结算；不可访问及检查失败直接提交对应终态 |
| Sync | `GET https://api.scratch.mit.edu/projects/{id}` | 需要重新取得有效元数据或短期令牌时调用；立即交接可复用 Discover 的响应 |
| Sync | `GET https://projects.scratch.mit.edu/{id}?token={project_token}` | 首采、内容可能已变或已有项目文件不可复用时调用。对原始文件字节计算 SHA-256 |
| Sync | `GET https://assets.scratch.mit.edu/internalapi/asset/{md5ext}/get/` | 下载缺少或未核验的素材。主 CDN 未取得有效素材时按重试策略复核，并检查 `cdn.assets.scratch.mit.edu` 备用入口。仅补素材时使用现有版本的引用清单 |
| Sync | `GET https://cdn2.scratch.mit.edu/get_image/project/{id}_480x360.png` | 首次获取、对象不可用或本次元数据表明缩略图已变时调用 |
| Sync | Kodo 客户端与 PostgreSQL 客户端 | 先直接写入或复用已校验对象，再在一个 PostgreSQL 事务中提交观察、业务历史、适用的同步基线与本轮结果 |

所有 Scratch 请求通过同一限速入口。批量指本地批量读取、领取和派发，元数据按项目 ID 请求。PR #10 的管理接口 `GET /api/v1/admin/collection-runs/{runId}`、`…/{runId}/results` 和 `…/{runId}/request-stats` 用于读回运行摘要、逐项状态和请求统计。 [技术设计 #2 附录 A](https://github.com/goplus/rescratch/issues/2) · [PR #10 管理接口 §5](https://github.com/goplus/rescratch/pull/10/changes)

**批量实采的启动条件。** 先完成 #4 任务 1 的响应时间基线，确认各接口基线、总速率和降速阈值已写入配置并通过评审。此之前只做离线开发和少量手工验证。按 #2 §4.5 执行限速，收到 `429` 立即全局减半并遵守 `Retry-After`。每个接口以最近 5 分钟的 p95 对比同小时基线，超过 2 倍时减半，超过 3 倍时全局暂停 10 分钟。错误率按最近 5 分钟全局 HTTP 尝试计算，分子为 5xx 与超时次数，分母含重试在内的已结束尝试。建议累计至少 100 次尝试才判断错误率是否超过 1%，超过则全局暂停 10 分钟，具体最小样本量随基线评审确定。样本不足时仍执行 `429` 和响应时间规则。暂停后从低速重新开始，响应恢复至基线 1.2 倍以内并保持 10 分钟后，每 10 分钟恢复 10%，不超过配置上限；对照地址也变慢时暂缓加速。每次降速、暂停和恢复记录时间、触发接口或全局统计、原因及调整前后速率。事件写入 `control_events`，降速和暂停分别增加 `throttle_count` 和 `pause_count`。 [M1 验收 #4 任务 1](https://github.com/goplus/rescratch/issues/4) · [技术设计 #2 §4.5](https://github.com/goplus/rescratch/issues/2)

### Discover 给 Sync 的批次字段

Discover 将下面的批次交给同进程的 Sync Worker。用 JSON 展示字段，进程内直接传值。

```json
{
  "run_id": "6f291eca-e581-4b93-99f0-bf6e8eb96668",
  "project_ids": [1444034134, 1444034135]
}
```

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| `run_id` | UUID，必填 | 对应本轮 `collection_runs.run_id`，续跑沿用 |
| `project_ids` | `bigint[]`，必填 | 非空正整数数组，批内无重复。每项都对应本轮一条已领取的 `collecting` 行 |
| 进程内元数据 | 可选，按 `project_id` 关联 | 同进程立即交接时可传已校验的响应及 `observed_at`。Sync 复用响应时沿用原观察时间；恢复后重新请求时使用新响应的观察时间 |

数组为空时跳过派发。Sync 用 `(run_id, project_id)` 从 PostgreSQL 读取逐项状态，并结合元数据与持久化基线决定下载源码或仅补素材。Sync 直接写入或复用 Kodo 对象，再在 PostgreSQL 中提交逐项结果，包含 `status`、适用的 `observation_id`、`version_id`、`missing_asset_count`、`missing_assets`、`error_code` 和 `finished_at`。逐项结果行就是批次进度。临时 token 仅在内存传递，写请求审计前移除。 [PR #10 模型 §5、§7、§18](https://github.com/goplus/rescratch/pull/10/changes)

Sync 只有在立即使用 Discover 已确认公开的响应时才复用其元数据及 `observed_at`。只收到 ID、恢复执行或需刷新令牌时重新请求。项目文件返回 `403` 时允许刷新令牌并重试一次。收到新响应后，用该响应重新确认公开性、读取最新持久基线并选择动作。例如，Discover 原先只安排补素材，Sync 刷新发现 `modified` 已变，就重新下载源码并按新版本检查素材。刷新后若不可访问或检查失败，提交相应终态并停止内容下载。提交成功观察使用实际决定本次动作的响应及其接收时间。推进 `verified_modified_at` 使用与成功保存源码对应的该响应的 `history.modified`。

刷新后重试项目文件仍返回 `403` 时，记 `failed`，`error_code=PROJECT_FILE_FORBIDDEN`，保留原源码水位。

### 素材、缩略图与源码水位

解析项目文件后，`md5ext` 必须完整匹配 PR #10 规定的 `^[a-f0-9]{32}[.][a-z0-9]{1,16}$`，才能进入 URL、对象键或素材引用记录。不合法时记 `failed` 和 `INVALID_ASSET_REFERENCE`，停止该项目的素材处理，不创建新版本或素材引用，保留原源码水位。素材下载后对原始字节计算 MD5，与 `md5ext` 的前 32 位比较，一致后才能登记或复用内容对象。 [PR #10 模型 §9](https://github.com/goplus/rescratch/pull/10/changes)

Discover 检查本地缩略图对象是否已验证、可用，且成功取得该对象时的上游 `modified` 与当前元数据一致。任一条件无法确认时交给 Sync。Sync 负责获取或复用缩略图。所需缩略图在重试后仍无法取得或保存时，记 `failed` 和 `THUMBNAIL_UNAVAILABLE`。保留已归档的缩略图及其原核验依据，失败项不计入素材缺件，下一轮再次检查。源码已校验并成功入库时仍可推进源码水位。 [技术设计 #2 §4.2、附录 A.2](https://github.com/goplus/rescratch/issues/2)

主 CDN 未取到有效素材时，先按共享策略重试，再用备用 CDN 复核。任一来源取得并通过校验即可保存该素材。两路都给出可判定的缺失或校验失败结果，才确认缺项。任一路最终仍超时、限流或 5xx 且没有成功结果时，保留无法确认的错误原因。

| 处理结果 | 当前作品终态 | `verified_modified_at` |
| --- | --- | --- |
| 项目文件有效，必需素材均已验证或可复用 | `complete` | 新下载源码核验并完成必要入库后，以对应响应的 `modified` 推进。复用原版本时沿用原值 |
| 项目文件有效，所有未取得的素材都经重试与备用 CDN 确认缺失或校验失败 | `partial`，保存缺件快照 | 源码核验并入库后照常推进；同一 `modified` 下次只补素材 |
| 存在无法确认原因的素材缺项，重试耗尽 | `failed`，写入 `error_code` | 已核验源码完成必要入库时仍可推进；素材仍待核验。源码未成功入库时保留原值 |
| 项目文件下载、校验或必要入库失败 | 可提交结果时记 `failed`，带原因码 | 保留原值；下轮即使上游 `modified` 与失败尝试相同也要重试源码 |

素材可用性更新后，重新计算版本完整性。过去轮次的 `missing_assets` 保留当时的快照。 [M1 验收 #4](https://github.com/goplus/rescratch/issues/4) · [#14 源码水位约定](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362)

### 数据存储

| 时点 | 存储位置 | 保存内容 |
| --- | --- | --- |
| 初始化 | PostgreSQL `collection_runs`、`collection_run_results` | 一条轮次记录及 1,000 条 `pending` 结果行；全部项目 ID 可按 `run_id` 查出 |
| 领取 | PostgreSQL `collection_run_results` | 将该批项目置为 `collecting`，记录开始时间，保留逐项重试统计 |
| 每次 HTTP 尝试结束 | PostgreSQL `request_attempts` | `run_id`、`project_id`、端点类型、脱敏请求目标、请求时间、响应状态、耗时、字节数、重试序号和错误码 |
| 内容准备完成 | Kodo 和 PostgreSQL 对象索引 | Kodo 保存原始项目文件、已校验素材、需要保存的缩略图及脱敏元数据快照；`blobs` 和 `assets` 保存对象引用、哈希、大小及校验状态 |
| 项目提交 | PostgreSQL `projects`、`observations`、`project_versions`、`project_version_assets`、`version_history` | 作品当前信息与版本指针、本次观察、源码摘要、素材引用和完整性。内容实际切换时追加版本历史 |
| 属性、指标或脱敏元数据发生变化 | PostgreSQL `project_attribute_history`、`project_metric_history`、`raw_metadata_snapshots` | 保存属性与互动数据的变化区间，以及需要保留的脱敏快照引用 |
| 项目终态 | PostgreSQL `crawl_state`、`collection_run_results` | 按源码水位判定表更新基线并持久化本轮结果。确认的素材缺项进入本轮结果快照 |
| 首次未收录且不可访问或公开性检查失败 | PostgreSQL `request_attempts`、`collection_run_results` | 保留请求记录和对应终态。已有归档时另提交本轮观察 |

网络下载和 Kodo 对象写入在数据库事务外完成。逐项提交函数按 `(run_id, project_id)` 锁定结果行，在一个短事务中幂等提交观察和终态。结果已到终态时读取已有结果。Kodo 写入成功但事务未提交时，续跑可按内容键复用已校验对象。临时 token 不进入 PostgreSQL、Kodo 或日志。 [PR #10 模型 §6–19](https://github.com/goplus/rescratch/pull/10/changes)

### 恢复与验收

- M1 进程入口负责启动接管，在启动定时器和 Worker 之前取得同一实例目录的本机独占进程锁，持有到退出。锁被占用时不接管。取得锁后读取原 `running` 轮次，以 `config_path` 定位原清单，按 `config_sha256` 核对原始字节并核对结果行，沿用原 `run_id`，在短事务中把中断的 `collecting` 行拨回 `pending`。已到终态的项目保留原结果。
- 原运行数据不一致、无法按原清单和配置恢复时，记录原因并将旧轮次标为 `failed`，写 `finished_at`。数据库暂时不可用时停止派发，保留待恢复状态。正常轮次的 1,000 条结果全部到达终态后，标记运行 `succeeded` 并写 `finished_at`。单个作品失败计入本轮统计。
- 用同一清单跑两轮，确认正常结算时四类终态之和为 1,000。按 `(run_id, project_id, endpoint_kind)` 查 `request_attempts`，离线正常响应下，完整且未变的作品只有一次 `metadata` 请求。模拟上轮源码下载失败且本轮 `modified` 与失败尝试相同，确认本轮仍有 `project_file` 请求。
- 对 Discover 首次检查和 Sync 刷新分别模拟 `public=false`、缺少 `public` 及 ID 不匹配，核对终态、无内容请求和基线保留。模拟刷新后 `modified` 改变，核对从补件切换到下载源码，并使用新响应的观察时间及修改时间入库。
- 验证无效 `md5ext` 不产生素材请求、对象写入或引用记录，素材字节的 MD5 不匹配时无法登记为可用。已有源码且仅需补缩略图时，只派发缩略图请求；失败后核对终态、原因码及旧缩略图保留。源码刷新令牌后仍为 `403` 时，核对只刷新一次、终态为 `failed`、原因码为 `PROJECT_FILE_FORBIDDEN`、源码水位保留。
- 分别在逐项事务提交前和提交后、Worker 继续处理前中断。重启后，前者重新处理，后者保留原观察和终态。另以离线慢响应和 `429` 验证降速、暂停、恢复、`Retry-After` 与控制事件记录。
- 用可控时钟验证错误率统计窗口、最小样本量和超过阈值暂停的边界。低于样本量门槛时仍应执行 `429` 规则。

#### 两轮联调用例 · 源码已入库，第二轮补齐素材

假设项目 `1444034134` 首次采集时公开，`modified=M1`。源码只引用一个外部素材 `A`，本地无源码、素材和缩略图对象。两轮都由 Sync 立即复用 Discover 的元数据。

| 轮次 | HTTP 尝试 | 交给 Sync | 持久化结果 |
| --- | --- | --- | --- |
| 第 1 轮 | `metadata`、`project_file` 和 `thumbnail` 各一次，均成功。素材 A 经主 CDN 重试和备用 CDN 复核，均确认缺失，逐次记 `asset` 或 `asset_backup` | `{run_id: R1, project_ids: [1444034134]}` 和内存中的首轮元数据、观察时间 | 保存源码版本 `V1` 和缩略图，`verified_modified_at=M1`。版本不完整，首轮 `partial`，`missing_assets` 记录 A |
| 第 2 轮 | `metadata` 一次，确认 `modified=M1` 且缩略图可复用。`asset` 一次，校验成功。`project_file`、`thumbnail`、`asset_backup` 均为零次 | `{run_id: R2, project_ids: [1444034134]}` 和内存中的第二轮元数据、观察时间 | 复用 `V1` 和缩略图，登记 A 并更新版本完整性，本轮 `complete`。源码水位仍为 `M1`，首轮缺件快照保留 |

