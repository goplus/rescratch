# M1 Sync 与 Storage Spec

## 目录

- [1. 首版范围](#1-首版范围)
- [2. Discover → Sync](#2-discover--sync)
- [3. Sync → Storage](#3-sync--storage)
- [4. 写入顺序和恢复](#4-写入顺序和恢复)
- [5. 版本、数据归属和读取](#5-版本数据归属和读取)
- [6. 协议范围](#6-协议范围)
- [7. 验收标准](#7-验收标准)

## 1. 首版范围

调度端向 Sync 提交作品 ID。Sync 管采集任务和重试，Git Server 管作品成果。Git Server 内的 Catalog 决定作品版本、观察和历史，Storage 管仓库、对象、快照和文件。两组接口和返回码见[归档成果交接](api/catalog.md)与[通用仓库接口](api/storage.md)。下图为目标调用关系；独立 Sync 入口和 Web 读取切换由 [#53 的 PR3](https://github.com/goplus/rescratch/issues/53) 接入。

```mermaid
flowchart LR
    Scheduler[调度端] -->|作品 ID 批次| Sync
    Sync -->|请求元数据、源码、素材| Scratch
    Sync -->|运行、任务和恢复计划| Tasks[(Sync 表)]
    subgraph GitServer[Git Server]
        Storage[Storage]
        Catalog[Catalog]
        Web[Web]
        Catalog -->|在同一次事务中提交快照| Storage
        Web -->|读作品、版本和历史| Catalog
        Web -->|Go 接口，按提交读| Storage
    end
    Sync -->|HTTP 上传对象| Storage
    Sync -->|HTTP 查状态、发布及取回执| Catalog
    Clients[Web 前端 / CLI] -->|只读 API| Web
```

### 规范依据

| 依据 | 落入本 Spec 的约束 |
| --- | --- |
| [#13](https://github.com/goplus/rescratch/pull/13) | 固定 1,000 个作品及清单 SHA-256，两轮使用同一清单。 |
| [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) | 单采集进程重启后续跑原轮次。源码水位与素材补偿独立。 |
| [#15](https://github.com/goplus/rescratch/pull/15/files) | Discover 做公开性和变化检查，向 Sync 交接需要采集或补件的任务。 |
| [#16](https://github.com/goplus/rescratch/issues/16) · [#52](https://github.com/goplus/rescratch/issues/52) | Storage 管理仓库快照与 refs，Catalog 保存作品与快照的映射，Web 按固定快照读取。 |
| [#10](https://github.com/goplus/rescratch/pull/10) · [#17](https://github.com/goplus/rescratch/pull/17) | 以现有十四张表和行模型为基础，明确复用与调整。 |
| [#18](https://github.com/goplus/rescratch/issues/18) · [#19](https://github.com/goplus/rescratch/pull/19/files) | 保留 Web/CLI 的版本选择、历史详情、缺件、原件与流式 ZIP 契约。 |

## 2. Discover → Sync

运行入口用固定清单在同一事务初始化运行及逐项记录，清单原始字节的摘要写入 `collection_runs.config_sha256`。Discover 按队列空位领取任务，校验上游元数据并交接需要 Sync 的项目。

交接用有界队列，PostgreSQL 中的 `(run_id, project_id)` 行负责持久化进度。批次只是分派单位，每个项目独立结算。Discover 可直接结算已确认不可访问、检查失败或完整未变化的项目，Discover 和 Sync 共用同一个业务提交函数。 [#13](https://github.com/goplus/rescratch/pull/13) · [#14](https://github.com/goplus/rescratch/issues/14) · [#15](https://github.com/goplus/rescratch/pull/15/files)

### 采集进程内的交接接口

```go
type ProjectTask struct {
    ProjectID int64
    Metadata  *CheckedScratchMetadata
}

func (q *Queue) SubmitBatch(ctx context.Context, runID uuid.UUID, tasks []ProjectTask) error
```

### 队列与 Worker

- Discover 按实际空位组批，每项对应本轮已领取的项目。队列按 `(run_id, project_id)` 去重，跳过已有终态的项目。按去重后实际需要入队的任务数原子检查容量。全部接收返回 `nil`。容量不足时整批拒绝并返回 `ErrQueueFull`，Discover 用 `errors.Is` 判断，暂停领取后重试原批次。上下文取消返回 `ctx.Err()`。Worker 数量限制执行并发，各项目独立结算。结果从 PostgreSQL 读取，管理查询沿用 #19。
- 一轮采集分成三段流水线：并发检查元数据、按作品并行采集、全轮共享素材池。每段队列都有容量上限，下游满时上游等待，不再继续领取数据库任务。检查结果逐条交接，不等待整批返回；元数据、源码、素材、缩略图和重试共用同一个限速器，并发度只影响本机调度，不改变每秒请求上限。并发参数由 `-workers`、`-metadata-workers`、`-asset-workers` 提供，其中 `-workers` 以本次启动值为准并覆盖轮次记录中的旧值。
- 阶段耗时按实际操作分别采样，外层扣除嵌套等待和上传。已领取作品等检查、检查结果等作品线程、素材等素材线程各记一次排队。多个并发素材分别累计，作品线程等待素材汇总的时间不再计入。操作与字段见[接口说明](api/sync.md#采集阶段耗时)。
- 每次领取在内存累计增量，保存发布计划、退回待重试、写入终态时随业务事务提交。重启后只追加新操作。作品级退避在普通领取或重放领取时记一次 `retry_after - retry_since`，轮次暂停与到期后的额外等待不计入。结算耗时截至业务更新返回。
- 单作品时间预算由 `-project-time-budget` 给出，从首次元数据检查开始计时，覆盖此后的排队等待和发布。超时只结算当前作品，已有发布计划的作品保留计划等待重放。
- 本轮中止时，已领取但仍在检查阶段的作品退回 `pending` 并按领取次数延后重领；已进入采集的作品沿用恢复流程。暂停到达前已结算的作品保持原结果。
- `Metadata` 可选，包含已验证的公开元数据、`observedAt` 和短期令牌，仅在立即交接时复用。没有可复用的元数据时重新请求并校验。令牌仅在内存中传递。
- `Collector.RunRound` 在领取前要求正的元数据有效期，并检查 Storage 和状态读取、缩略图写入、业务发布回调。

### 执行失败与重试

- PG 暂态故障在进程内有限重试。发布结果未知或本地结算失败时保留原计划和未终态的任务，恢复时按第 4 节查询或重放。全部任务达到终态后才结算轮次。

### 公开性校验与文件采集

- 下载内容前须取得 ID 匹配、`public=true` 的有效响应。明确非公开或元数据 404 记 `inaccessible`，已有作品记 `gone` 并保留归档。无法确认公开性记 `failed/PUBLIC_STATUS_UNCONFIRMED`。项目文件 403 可刷新令牌一次，刷新后仍公开且文件仍返回 403 时记 `failed/PROJECT_FILE_FORBIDDEN`。
- 携带项目令牌的原件请求仅发送到可信 HTTPS 项目主机。默认主机为 `projects.scratch.mit.edu`，离线联调可通过 `Scratch.ProjectHost` 显式指定受信任的测试主机。
- 先检查第 4 节的待补件记录。没有可复用的待补件源码，且遇到首采、水位为空或变化、已归档源码不可用时，获取原件并计算原始字节的 SHA-256。相同水位且源码可复用时，按已归档引用补当前缺件或按需补缩略图。完整且对象可复用时，只请求元数据。所有上游尝试共用限速入口并逐请求审计，重试遵循基线策略及 `Retry-After`，审计移除令牌。 [#4](https://github.com/goplus/rescratch/issues/4) · [#15](https://github.com/goplus/rescratch/pull/15/files)

### 项目结算状态

| 记录 | 错误码 |
| --- | --- |
| 单次上游请求 `request_attempts.error_code` | `UPSTREAM_HTTP_<状态码>`、`UPSTREAM_NETWORK_ERROR`、`UPSTREAM_RESPONSE_TOO_LARGE`、`INVALID_METADATA`、`EMPTY_PROJECT_FILE`、`ASSET_HASH_MISMATCH`、`INVALID_THUMBNAIL`。 |
| 项目结算 `collection_run_results.error_code` | 采集结果包括 `PUBLIC_STATUS_UNCONFIRMED`、`PROJECT_FILE_FORBIDDEN`、`PROJECT_FILE_UNAVAILABLE`、`INVALID_PROJECT_FILE`、`INVALID_ASSET_REFERENCE`、`ARCHIVE_UNAVAILABLE`、`ASSET_UNCONFIRMED`、`THUMBNAIL_UNAVAILABLE`、`COLLECTION_BUDGET_EXCEEDED`。上游临时故障按任务重试，预算用尽后记 `UPSTREAM_NETWORK_ERROR` 或 `UPSTREAM_HTTP_<状态码>`。任务恢复可能返回 `NO_PROGRESS`、`INVALID_PUBLICATION_PLAN` 或 `PUBLICATION_RECEIPT_MISMATCH`。归档拒绝时记录服务错误码，未约定的 HTTP 响应使用 `ARCHIVE_HTTP_<状态码>`。 |

归档预检、读取或写入遇到暂态故障时，按第 4 节重试。没有发布计划的作品在第三次领取仍遇到归档暂态故障时结算为 `failed/ARCHIVE_UNAVAILABLE`，`last_failure_reason` 保存最后一次 HTTP 状态或故障类别。源码已保存、上游素材仍无法确认时记 `failed/ASSET_UNCONFIRMED`，按第 4 节保留待补源码。

采集进程共用限速入口。同一波 429 只降速一次，降速写入轮次控制事件，调节后的请求间隔最多为 10 秒，低于该速率的初始配置继续使用自身间隔。仅处理 429 和 503 的 `Retry-After`，接受 24 小时以内的等待值。无效或超出上限的头部按普通上游失败处理。有效等待超过 10 分钟时中止本轮执行，保留未终态任务，递增 `pause_count` 并在 `pause` 控制事件中记录 `resume_at`。若多个在途响应均要求停轮，记录其中最晚的恢复时间。恢复入口须等待至该时间。

| 状态 | 结算条件 |
| --- | --- |
| `complete` | 已验证原件和全部要求的外部素材可用，所需缩略图归档成功或可复用。 |
| `partial` | 已验证原件可用，缺件已通过主、备用来源及限定重试确认，所需缩略图归档成功或可复用。记录引用和原因。 |
| `inaccessible` | 元数据 404 或匹配项目明确非公开。已有归档仍可读。 |
| `failed` | 公开性不明、原件失败、未能确认素材缺失或所需缩略图未能归档等。保留具体原因。 |

### 源码水位与素材校验

采用 #15 的 `THUMBNAIL_UNAVAILABLE` 轮次口径，独立计算文件快照完整性。源码已核验且已写入业务映射时，即使本轮缺件或缩略图失败，也可推进对应的 `verified_modified_at`。源码失败、映射未提交或迟到观察早于当前有效源码观察时保留当前水位。

Scratch 3 造型或声音省略 `md5ext` 时，从 `assetId` 和 `dataFormat` 生成该值。素材必须在拼 URL 或使用文件名之前校验 `md5ext` 完整匹配 `^[a-f0-9]{32}[.][a-z0-9]{1,16}$`，并核验下载字节 MD5。非法引用提交 `failed/INVALID_ASSET_REFERENCE`。网络或 Kodo 故障按故障记，只有已核实的上游缺件才可登记 `partial`。源码已校验并存储，但素材因暂态故障无法确认时，按第 4 节保存可复用的源码引用。 [#10](https://github.com/goplus/rescratch/pull/10) · [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#15](https://github.com/goplus/rescratch/pull/15/files) · [#16 §7](https://github.com/goplus/rescratch/issues/16)

## 3. Sync → Storage

一个 Scratch 作品映射到一个稳定的 `repoId`，由 Catalog 在 `sync-state` 中返回，包括未收录的作品。Storage 只处理仓库 ID、相对路径、普通文件字节、快照和引用。每个仓库有一个 `refs/heads/main`。目录由文件路径隐式形成。首版提交采用**全量文件清单、只上传缺少的对象**。替换文件时同路径引用新对象，删除文件时从新清单省略。旧提交可继续访问原清单。

### 3.1 私有 Storage HTTP 路由

以下路径相对于 `/internal/v1/repos/{repoId}`。服务间经 HTTPS 调用，使用 `Authorization: Bearer <service-token>`。Storage 校验调用方身份与仓库权限。JSON 使用 lower camelCase，错误响应沿用 #19 的 `code`、`message`、`requestId` 和可选 `details`。对象响应返回原字节，类型为 `application/octet-stream`。Kodo 地址和凭据由 Storage 管理。Web 在 Git Server 内按固定提交读取文件清单和字节。 [#19 §1–2](M1接口文档设计.md)

| 方法与相对路径 | 请求 | 成功响应 |
| --- | --- | --- |
| `PUT`（仓库根路径） | 无正文，按稳定 `repoId` 创建或定位仓库 | 首次创建 `201`，已存在 `200`，均返回 `{ "repoId": "scratch-1001" }` |
| `POST /objects/check` | 查询已校验对象，见 §3.2 | `200`，返回可复用对象及缺失摘要 |
| `PUT /objects/{sha256}` | 原始字节，见 §3.3 | 首次建立仓库对象引用返回 `201`，已有引用返回 `204` |
| `GET /objects/{sha256}` | 无正文，Sync 用于读取待补件源码 | `200`，流式返回该仓库已登记的对象 |
| `GET /refs/heads/main` | 无正文 | `200`，返回 `{"commitId":"c-001"}`，空引用返回 `{"commitId":null}` |
| `PUT /operations/{operationId}` | 提交全量文件清单，见 §3.4 | 首次提交返回 `201`，重放返回 `200`，均返回持久回执 |
| `GET /commits/{commitId}/files` | 无正文，按指定提交列文件 | `200`，返回 `{ "files": [...] }`，条目为 §3.4 的 `path`、`sha256`、`size`，按路径字节序排列 |
| `GET /commits/{commitId}/file?path=...` | `path` 为 URL 编码的 UTF-8 相对路径 | `200`，以 `application/octet-stream` 流式返回原字节 |

XBuilder 保存后可用返回的 `commitId` 调用这两条读路由。Storage 先校验仓库读权限，再按仓库及该提交定位清单。文件路径解码后按 §3.4 校验，并从该清单查找对象。提交不存在返回 `404 COMMIT_NOT_FOUND`，路径不在清单中返回 `404 FILE_NOT_FOUND`。

通用仓库客户端更新 `main` 前读取 `GET /refs/heads/main`。Sync 发布作品时采用本次 `sync-state` 返回的 `headCommitId` 作为 `expectedHead`，待补件源码通过 `GET /objects/{sha256}` 读取。

仓库根路径的完整形式为 `PUT /internal/v1/repos/{repoId}`。路由中的 `repoId`、`operationId` 和 `commitId` 使用单个 ASCII URL 路径段，允许字母、数字、连字符和下划线。`sha256` 为 64 位小写十六进制。

### 3.2 查询可复用对象

`POST /objects/check` 接收 `objects` 数组，每项包含 `algorithm` 和 `digest`。每批最多 256 项，超限返回 `400 INVALID_ARGUMENT`，客户端应拆批。支持 `sha256` 与 `md5`。Scratch 素材从经格式校验的 `md5ext` 提取 32 位小写 MD5，在下载前查询。响应的 `available` 条目包含查询项和实际 `sha256`、`size`。`missing` 返回查无可用对象的查询项。Storage 按第 5 节解析 MD5 对应的已验证物理对象。

Storage 先校验目标仓库写权限。登记引用前，候选对象须已登记在调用方可读的仓库，或来自服务端明确允许共享的公开来源。只有通过该检查的候选才可登记到目标仓库并返回 `available`。无可复用候选时返回 `missing`，仅回显请求的查询项。

#### 请求示例

```json
{
  "objects": [
    {
      "algorithm": "md5",
      "digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  ]
}
```

#### 响应示例

```json
{
  "available": [
    {
      "algorithm": "md5",
      "digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      "size": 2048
    }
  ],
  "missing": []
}
```

### 3.3 上传对象

`PUT /objects/{sha256}` 使用 `Content-Type: application/octet-stream` 和 `Content-Length`，正文为原始字节。上传 Scratch 外部素材时携带 `X-Content-MD5`，值为 `md5ext` 中的 32 位小写 MD5。Storage 流式校验字节数和 SHA-256，存在 MD5 请求头时一并校验。新对象按 SHA-256 建索引，MD5 作为经过校验的辅助摘要保存。请求摘要与实际字节不符时返回 `400 OBJECT_HASH_MISMATCH`。

首次建立本仓库的对象引用时返回 `201`。已有引用且对象可用时返回 `204`，包括使用原摘要成功修复物理对象的情况。两种响应均无正文。摘要或长度不匹配时返回 `400`，且不会登记为可用对象。

### 3.4 提交快照

`PUT /operations/{operationId}` 的正文为 `application/json`。更新 `refs/heads/main` 时使用 `mode: "main"` 和 `expectedHead`，首次提交时 `expectedHead` 为 `null`。Storage 以它为父提交并执行 CAS。

脱离 ref 时使用 `mode: "detached"` 和 `parentCommitId`，无父提交时传 `null`。两种模式均要求 `files`，并拒绝另一模式的父版本字段。空快照使用 `[]`。下例为更新已有 `main`。

通用仓库客户端可附带可选的 `message` 记录提交说明。同一操作重放时沿用原说明，修改说明会返回 `OPERATION_MISMATCH`。

```json
{
  "mode": "main",
  "expectedHead": "c-001",
  "files": [
    {
      "path": "project.json",
      "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      "size": 2048
    }
  ]
}
```

首次提交成功返回 `201`。同一请求重放返回 `200` 和原回执。回执含 `operationId`、`commitId`、`treeDigest`、`ref` 和 `previousCommitId`。`main` 模式下 `ref` 为 `refs/heads/main`，`previousCommitId` 取该提交记录的父提交。脱离 ref 时后两项为 `null`。Storage 从不可变的提交行重建回执。

#### 路径校验、幂等与事务

- 文件使用 UTF-8 相对 POSIX 路径，按路径字节序排序。拒绝绝对路径、空段、`.`、`..`、反斜线、NUL、控制字符、重复路径、文件与目录前缀冲突及 Git 保留的 `.git` 路径段。接收端核验仓库权限。提交事务根据已校验的对象索引核对引用、大小和摘要。文件字节在上传时校验。只允许普通文件，统一文件模式。对象请求直接流式处理，清单只带引用。
- 相同 `(repoId, operationId)` 和相同规范请求返回原回执，即使 ref 此后已移动。相同 operationId 携带不同规范请求返回冲突。不同 operationId 可以提交同树，例如 A → B → A 或独立归档迟到观察。提交 ID 由 Storage 分配并随回执固定。tree 摘要使用 SHA-256。按路径字节序排序后，用 Go `encoding/json.Marshal` 默认转义编码结构体切片。字段依声明顺序为 `path`、`sha256`、`size`，分别使用字符串、64 位小写十六进制摘要字符串和非负 `int64`。空清单编码为 `[]`。回执的请求比较使用同一规范清单。两者独立于原始源码 SHA-256 和未来 Git OID。
- Storage 在 PostgreSQL 短事务中锁定仓库行，先按 `(repo_id, operation_id)` 查找提交。已有提交时，比较 `mode`、对应的 `expectedHead` 或 `parentCommitId` 与记录的父提交，以及完整规范文件清单。匹配时直接返回原回执。新操作在同一事务写入提交，`main` 模式按 `expectedHead` 对 `main_commit_id` 执行 CAS，比较时将两个 `null` 视为相等。CAS 失败时整个提交事务回滚。脱离 ref 的提交只写提交行。对象字节在入事务前校验，事务内只核对对象索引。M1 暂缓自动孤儿回收，Kodo 对象前缀停用自动过期。启用回收前须能识别历史提交、待提交计划和待补件记录引用的对象。

#### 摘要测试向量

编码字节

```json
[{"path":"素材/a\u0026b.svg","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size":3}]
```

SHA-256

```text
a734761defc65315d35d35c5a23a0f36396289c1b70e97debd7b812fe2dcea52
```

### 3.5 HTTP 错误响应

| HTTP | 稳定错误码 | 处置 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT`、`OBJECT_HASH_MISMATCH` | 修正参数、长度或对象字节。 |
| 401 / 403 | `UNAUTHENTICATED` / `PERMISSION_DENIED` | 凭据无效时返回 `WWW-Authenticate: Bearer`。身份有效时按仓库权限判断。 |
| 404 | `REPO_NOT_FOUND`、`OBJECT_NOT_FOUND`、`COMMIT_NOT_FOUND`、`FILE_NOT_FOUND` | 区分缺少的仓库、对象、提交或路径。 |
| 409 | `OBJECT_REQUIRED` | 补齐或登记对象后重放原请求。 |
| 409 | `REF_CONFLICT`、`OPERATION_MISMATCH` | ref 冲突在 `details.currentHead` 返回当前提交 ID，空引用为 `null`。同键异参记录冲突原因。 |
| 503 | `STORAGE_UNAVAILABLE` | 对象物理丢失或后端暂时不可用时重试，必要时按摘要修复。 |

## 4. 写入顺序和恢复

### 写入顺序

1. **准备文件。** 新任务从 Catalog 读取一次作品状态，在返回的仓库内核验或上传原件、素材及附件。已有待发布计划的任务直接恢复原计划。
2. **保存计划。** Sync 按 `(run_id, project_id)` 保存完整发布请求和稳定的 `publicationId`。替换文件树时固定观察到的仓库头，复用文件树时固定对应的 `commitId`。计划包括脱敏观察、素材与缺件、对象引用和适用的文件清单。
3. **统一发布。** Sync 向 Catalog 提交计划。Catalog 和 Storage 在 Git Server 内共用同一数据库事务，提交适用的快照和主线更新、作品记录、观察、历史及回执。任一步失败则全部回滚；已上传的对象可供重试。HTTP 超时后用原发布编号查询回执或原样重放。明确的 `REF_CONFLICT` 结束这份计划。
4. **结算任务。** Sync 收到回执后，在自己的事务中写回归档结果、适用的源码水位和任务终态，并清除计划。本地结算失败时，恢复后复用原回执。请求带元数据或源码时，回执必须给出正整数观察编号。未收录的作品在请求不带元数据时只生成回执，`failed` 和 `inaccessible` 的观察编号均可为 `null`。请求含 `source` 时，Sync 核对版本、提交和缺件。请求不含 `source` 时，回执的 `versionId`、`commitId` 为 `null`，`missingAssets` 为空列表。因素材未确认而失败的任务仍在本地记录已确认的缺件，并保留待补源码。

### 失败分类与恢复

| 类别 | 判定依据 | 处理 |
| --- | --- | --- |
| 系统级 | 数据库不可写、执行锁丢失、进程退出、上游要求全局暂停 | 中止本轮并保留进度，按原 `runId` 续跑 |
| 任务级 | 单个作品的 4xx/5xx、归档 5xx、连接断开、调用超时 | 按尝试次数延后重领，其余作品继续 |
| 明确拒绝 | `403`、`REF_CONFLICT`、无效作品 ID | 直接结算终态，不重试 |

任务等待重试时退回 `pending`，清空执行阶段，间隔为 5 秒乘以已尝试次数。无计划的任务在第三次领取仍失败时结算为 `failed`。已保存计划且发布结果未知时，保留原编号和请求，到 `retry_after` 再次重放。明确拒绝或回执不匹配时只结算当前作品。发布和补传对象的认证失败共用三次预算。

恢复时，Sync 取首次领取时间、最近阶段更新时间、最近一次请求完成时间三者的最晚值。无发布计划且超过 10 分 45 秒没有进展时，领取次数未用尽的任务退回 `pending`，用尽的结算为 `failed/NO_PROGRESS`。旧任务缺少阶段更新时间时使用另外两项。

### 素材暂态失败

本次采集已获取原件字节、完成校验并确认原件已存入 Storage 时，若主、备用素材源均未能提供可用素材，且遇到上游暂态故障，Sync 在任务退回 `pending` 或重试耗尽结算为 `failed` 的同一事务中写入 `pending_source_retries`。直接复用已发布的同水位源码引用时无需写入待补记录。素材缺失仍无法确认并以 `ASSET_UNCONFIRMED` 结算时，也在同一事务中写入待补引用。已有记录时，仅当本次 `observed_at` 严格晚于已有记录才原子替换。同一时间和更早的观察均保留已有记录。该表以 `project_id` 为主键，保存 `observed_at`、`modified`、仓库 ID 和源码对象的 SHA-256 引用。Sync 用仓库 ID 和 SHA-256 通过 Storage HTTP API 读取对象。`project_id` 无指向 `projects` 的外键，首次采集失败也可保存。已发布版本和 `verified_modified_at` 保持原值。

同轮重新领取或下一轮采集时，先重新确认公开性。若当前 `modified` 非空、与待补记录一致，且归档原件可读并通过 SHA-256 校验，则复用原件并只请求缺少的素材。若 `modified` 变化、为空或对象无法复用，则重新获取原件。Discover 发现待补件记录时将公开项目交给 Sync 处理。Sync 收到回执后，在采集任务结算事务内，成功发布源码时清理 `project_id`、`repo_id`、`modified` 和 `source_sha256` 均匹配且 `observed_at` 不晚于本次发布观察的待补记录。`modified` 使用 PostgreSQL `IS NOT DISTINCT FROM` 比较。结算为 `inaccessible` 时，按 `project_id` 和相同的观察时间条件清理。该记录仅供 Sync 恢复，其引用的对象纳入保留范围。

### 进程重启

重启先按 #14 确认旧采集进程已退出并取得同一运行锁，再校验原清单并恢复原轮次。未结算的 `collecting` 可重回 `pending`，有计划的任务优先恢复计划。未持久化计划时重新确认公开性及当前上游版本，对象按摘要复用。已落地终态的任务不再发请求。 [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#15](https://github.com/goplus/rescratch/pull/15/files) · [#16 §7](https://github.com/goplus/rescratch/issues/16)

## 5. 版本、数据归属和读取

### 项目、版本与提交标识

| 身份 | 规则 |
| --- | --- |
| `projectId` / `repoId` | 前者为 Scratch 身份，后者为稳定的通用仓库身份。 |
| `versionId` | 原始源码字节 SHA-256，业务表以 `(projectId, versionId)` 定位。 |
| `historyId` | 一次源码切换事件，关联触发观察及当时快照。 |
| `commitId` | Storage 快照身份，包含文件树与父提交关系。Web 固定此 ID 读取。 |
| `operationId` / `publicationId` | 前者标识仓库内的通用快照操作；后者标识一个发布方的一次作品发布，供 Sync 和导入工具查询、重放回执。 |

### 文件布局与数据归属

Sync 生成的树保存原件与当次可用的外部素材。JSON 原件用 `project.json`，SB2 ZIP 用 `project.sb2`，Scratch 1.4 用 `project.sb`，未知格式用 `project.bin`。素材以经校验的 `md5ext` 命名。保留原件字节及内嵌资源。业务侧保存属性、指标、缩略图、脱敏元数据和缺件原因。Web 导出再按 #19 拼入 `source/project.json` 和 `source/version.json`，使用 `layoutVersion: 1`。 [#16 §6–9](https://github.com/goplus/rescratch/issues/16) · [#19 §4.2](https://github.com/goplus/rescratch/pull/19/files)

Storage 保存仓库、提交、清单、refs 和回执。`blobs` 是 Kodo 对象的唯一物理索引。Storage 负责登记源码和素材对象，清单以 SHA-256 标识内容并关联对应的 `blob_id`。素材行新增 `content_sha256` 保存已核验字节的 SHA-256，复用现有大小和物理位置字段。源码沿用 `content_hash` 中的 SHA-256。缩略图和脱敏快照由业务层按摘要归档。 [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#17](https://github.com/goplus/rescratch/pull/17)

### 素材复用与修复

Sync 在下载前从校验过格式的 `md5ext` 提取 MD5，通过 `POST /objects/check` 查找已校验且可用的素材。命中时复用响应的 SHA-256 与大小，Storage 在内部登记当前仓库的引用。查无可用对象时才向上游下载，校验 MD5、计算 SHA-256，再通过 SHA-256 地址上传原字节。已有仓库引用的已验证旧素材可沿用原 MD5 和物理键。补写已登记对象时必须匹配已登记的 SHA-256，摘要不符时报告校验失败。`md5ext` 用于上游下载和导出文件名。

### 数据库表调整

| 现有十四张表 | 处理 |
| --- | --- |
| `collection_runs`、`collection_run_results`、`request_attempts`、`crawl_state` | 复用运行、逐项结果、请求审计和源码水位。 |
| `project_attribute_history`、`project_metric_history`、`raw_metadata_snapshots` | 复用，分别保存元数据与指标历史。 |
| `projects`、`project_versions`、`observations`、`version_history` | 保留原业务身份。增加项目仓库映射、版本当前可用提交和观察对应固定提交。历史事件经触发观察定位归档。保留 `project_versions.project_blob_id` 和 `observations.project_blob_id` 的现有约束。 |
| `blobs`、`assets`、`project_version_assets` | 保留 `assets.blob_id` 和素材引用、查找及缺件诊断。共享 `blobs` 物理索引并扩充素材 SHA-256。 |
| 新增 | Storage 新增三张表，分别保存仓库及 `main`、仓库对象引用、提交及其操作标识。Sync 新增两张表，分别保存提交计划和待补件源码记录。 |

#### Storage 表

Storage 管理以下表。仓库内的提交和对象引用均使用带 `repo_id` 的键，保证引用属于同一仓库。`blobs` 继续作为唯一物理对象索引。

| 表 | 字段与约束 | 写入规则 |
| --- | --- | --- |
| `repositories` | `repo_id text` 为主键。`main_commit_id text` 可空，`(repo_id, main_commit_id)` 引用 `repository_commits (repo_id, commit_id)`。 | 创建仓库时 `main_commit_id` 为 `null`。更新 `main` 时在提交事务中按 `expectedHead` 执行 CAS。 |
| `repository_objects` | 主键 `(repo_id, sha256)`。`repo_id` 引用仓库，`blob_id bigint` 引用 `blobs.blob_id`。`sha256` 为 64 位小写十六进制。 | 上传成功或确认可复用对象时登记，可早于首个提交。按仓库读取对象时使用此关联，长度和物理位置从对应 blob 读取。 |
| `repository_commits` | 主键 `(repo_id, commit_id)`，唯一键 `(repo_id, operation_id)`。`repo_id` 引用仓库。`operation_id text` 和 `mode text` 非空，`mode` 取 `main` 或 `detached`。`parent_commit_id text` 可空，存在时引用同一仓库的提交。`tree_digest` 为 64 位小写十六进制，`files jsonb` 保存完整规范文件清单。 | 创建后固定。写入时逐项校验清单路径、大小和 `(repo_id, sha256)` 对象引用，根据 §3.4 计算 `tree_digest`。重放时按操作唯一键读取提交，比较规范请求并重建回执。 |

#### Sync 业务表

| 表 | 字段与约束 | 读写规则 |
| --- | --- | --- |
| `sync_commit_plans` | 每个 `(run_id, project_id)` 保存发布编号、请求摘要、阶段及完整发布请求。 | 按 §4 保存固定观察、对象清单及仓库头或复用的提交。首次发布与重试使用同一份计划。Sync 在本地任务结算的事务中清除已完成计划。 |
| `pending_source_retries` | `project_id bigint` 为主键，`repo_id text`、`source_sha256` 和 `observed_at timestamptz` 非空，`modified timestamptz` 可空。源码摘要为 64 位小写十六进制。`project_id` 独立于 `projects`，对象引用通过 Storage API 解析。 | 素材暂态失败时按 §4 的条件随任务退回 `pending` 或结算为 `failed` 写入，仅在观察时间严格晚于已有记录时替换。同轮重领或下一轮确认公开性和非空 `modified` 匹配后，按仓库和摘要取回并校验源码。Sync 在任务结算事务内按 §4 的条件清理记录。 |

`sync_commit_plans` 和 `pending_source_retries` 的 Storage 标识由 Sync 通过 HTTP 使用。Go 行模型和 PostgreSQL 迁移按以上字段与约束实现。

### 版本更新场景

Catalog 按 `(observedAt, observationId)` 升序重算源码切换，以同一顺序下最新的成功源码观察确定当前版本。Web 历史列表和 `resolve` 的 `~N`、时间点选择按同一键倒序读取切换，`~0` 的源码版本须与 `currentVersion` 一致。

| 场景 | Storage 和业务的变化 |
| --- | --- |
| 正常 A → B → A | 复用 A 的对象和文件树，两份源码内容，三次提交，三次业务切换。最后一条用 `content_reverted`。 |
| 同源码补件 | 新快照增加已校验文件，当前源码适用时推进 main。补齐非当前版本时保存固定提交并更新该版本可用映射。没有源码切换，旧观察及旧轮次缺件保留。 |
| 仅指标变化，或 modified 变化但原件和素材集合一致 | 更新适用观察、属性、指标和水位，沿用原文件提交。指标仅在数值变化时新增历史。 |
| 迟到源码观察 | 保存固定历史快照，按 `(observedAt, observationId)` 重算受影响的业务切换。仍构成切换的观察沿用 `historyId`，被归并的事件退出切换列表，按原 `historyId` 访问时返回 `404 HISTORY_NOT_FOUND`。对应源码仍可按 `versionId` 读取。排序早于当前成功源码观察时，保持当前版本、main 和水位。已有版本的可用提交仅在新清单保留此前已验证可用的所有文件时推进。业务 `~N` 遍历源码切换，按 UTC 日期查询返回当天全部切换。 |
| 内容对象丢失 | 文件读取报存储错误，按原摘要核验和修复。物理恢复同一字节允许复用原提交。 |

### Web 读取与导出

Web 沿用 #19 的路径。`resolve` 选定源码 `versionId`。普通 `versions/{versionId}/export` 在同一 PG 读视图固定该版本最新可用的 `commitId`、元数据和缺件清单，随后按该提交读取。历史详情读取触发事件的观察与当轮缺件。#23 的列表和详情从同一读视图读取当前版本的 `complete`、`assetCount` 和 `missingAssetCount`，与已发布的 `commitId` 对应。

缺件默认返回 `409 VERSION_INCOMPLETE`，显式允许时导出带缺件说明的 ZIP。弱 ETag 基于固定导出清单、布局、内容标识及缺件说明，补件后持旧 ETag 得到新 ZIP。304 判定不读对象正文。原件 ETag 仍基于源码 SHA-256。 [#16 §8–9](https://github.com/goplus/rescratch/issues/16) · [#18](https://github.com/goplus/rescratch/issues/18) · [#19](https://github.com/goplus/rescratch/pull/19/files) · [#23](https://github.com/goplus/rescratch/pull/23)

## 6. 协议范围

M1 验收 Storage 私有 HTTP 的对象读写、提交和固定快照读取。Git Smart HTTP、按 `historyId` 复现当时的 ZIP，以及独立部署 Discover 分别排期。 [#16](https://github.com/goplus/rescratch/issues/16) · [#19](https://github.com/goplus/rescratch/pull/19/files)

## 7. 验收标准

| 验收场景 | 可判定结果 |
| --- | --- |
| 通用文件树归档 | 用非 Scratch 的嵌套目录、文本及二进制文件提交两次，验证对象协商、替换、删除、CAS 冲突及按旧提交读原字节。通过私有 HTTP API 上传、提交和读取对象，通过 Web 的固定版本读取能力验证旧提交。首次上传返回 `201`，重复上传返回 `204`，首次提交返回 `201`。推进 `main` 后用返回的旧 `commitId` 列文件、读取原字节，缺少的路径返回 `404 FILE_NOT_FOUND`。 |
| 批次交接 | 用不同完成顺序的 Worker 跑两个批次。容量不足时返回 `ErrQueueFull`，该次提交不入队任何任务。重复交接和重启不重复结算，执行并发受 Worker 数量约束。 |
| 跨失败点恢复 | 分别在上传后、计划持久化后、Git Server 发布事务内、发布已提交但 Sync 尚未结算时中断。事务内失败要同时撤销快照和作品记录；提交后恢复要取回原回执，任务只结算一次。 |
| 业务时间与版本 | 验证 A → B → A、相同原件但 modified 变化、仅指标变化、迟到观察、源码失败后同水位重试。依次入库 X、B、A，且观察顺序为 X、A、B。查询 A 与 B 之间的时点应得到 A，当前版本仍为 B。 |
| 缺件及并发读取 | 部分缺件时默认 409。允许缺件可导出并有清单。补齐后持旧弱 ETag 得到 200 和新包，旧轮次仍显示缺件。并发发布时旧下载只读固定清单。模拟对象物理丢失和修复。 |
| 素材跨项目复用 | 两个项目引用同一素材，第二个项目对该素材发出 0 次上游下载请求。模拟下载字节 MD5 不匹配，确认该对象无法登记为可用。仅私有来源命中且调用方无读权限时，返回 `missing`，目标仓库未建立引用。 |
| 固定清单两轮 | 单机跑同一份 1,000 个 ID，两轮的四种终态分别合计 1,000。完整未变作品只发一次元数据请求。按 #4 统计取得率与完整导出率，离线重放使用原任务标识。 |
| PG 暂态故障 | 在写终态的业务事务注入一次 PG 失败，恢复后在原 `runId` 完成结算。该任务只有一个终态，本轮正常收尾。 |
| 发布回包丢失 | Git Server 提交后断开 HTTP 响应。用原 `publicationId` 重放完整请求，返回 `200` 和原回执，观察、历史和快照数量保持不变。 |
| 同 modified 补件 | 用尚无 `projects` 行的作品首采，模拟主、备用素材源持续返回 503。首次退回 `pending` 时即保存待补引用。作品持续公开、`modified` 非空且相同、归档原件可读并通过摘要校验时，同轮三次领取只请求一次 Scratch 原件。第三次结算为 `failed/UPSTREAM_HTTP_503`，保留待补引用，已发布版本和水位保持原值。素材恢复且下一轮仍满足复用条件时，直接补件并发布版本。单独验证 `modified` 变化后会重新获取原件。 |
| 同一时刻的源码切换 | 依次入库 A(t0)、A(t1)、B(t1)，再补录 t0 与 t1 之间的 C。重算后 A(t1) 新建历史事件，其 `historyId` 大于 B(t1) 的历史 ID。历史列表和 `~0` 仍以 B(t1) 为最新切换，`currentVersion` 为 B。 |
| 旧版本与待补记录 | B 等待补件时，先补录观察时间更早的 A 并模拟素材暂态失败。A 结算为 `failed`，B 的待补记录保留。A 后续成功归档时仍保留 B 的记录。发布与该记录匹配的 B 后，记录在同一业务事务内删除。 |
| 迟到观察归并历史 | 先入库 X，再入库 B 并记录 B 的 `historyId`。补录观察时间在两者之间、源码也为 B 的观察。原历史事件详情返回 `404 HISTORY_NOT_FOUND`，B 仍可按 `versionId` 读取。 |

### 验收顺序

先用通用文件树验收 Storage 读写与回执，再用离线 Scratch 样本验收任务恢复和 Web 映射，最后按 #4 跑正式样本及下游 `sb2xbp` 联调。可靠 changes 仍需有序持久发布设计，不能以最大 `historyId` 代替发布游标。 [#4](https://github.com/goplus/rescratch/issues/4) · [#16 §10](https://github.com/goplus/rescratch/issues/16)
