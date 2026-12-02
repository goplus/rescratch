# M1 Sync 与 Storage Spec

## 1. 首版范围

M1 定义两套接口。**Sync API** 接收一批作品 ID，由有界 Worker 逐项采集和结算。**Storage API** 提供通用仓库、对象协商、快照提交、引用更新和固定版本读取。Git Server 是一个服务，内部包含 Storage 和 Web。Web 通过 Go 接口读 Storage。Sync 同进程时也用 Go 接口，独立启动时走私有 HTTP 接口。标准 Git Smart HTTP 的范围见第 6 节。 [#16 §1–7](https://github.com/goplus/rescratch/issues/16)

```mermaid
flowchart LR
    Discover -->|run_id 与作品 ID 批次| Sync
    Sync -->|请求元数据、源码、素材| Scratch
    Sync -->|观察与版本映射| PG[(Scratch 业务 PG)]
    subgraph GitServer[Git Server]
        Storage[Storage]
        Web[Web]
        Web -->|Go 接口，按提交读| Storage
    end
    Sync -->|提交文件树与引用| Storage
    Web -->|业务查询| PG
    Clients[Web 前端 / CLI] -->|只读 API| Web
```

| 依据 | 落入本 Spec 的约束 |
| --- | --- |
| [#13](https://github.com/goplus/rescratch/pull/13) | 固定 1,000 个作品及清单 SHA-256，两轮使用同一清单。 |
| [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) | 单采集进程重启后续跑原轮次。源码水位与素材补偿独立。 |
| [#15](https://github.com/goplus/rescratch/pull/15/files) | Discover 做公开性和变化检查，向 Sync 交接需要采集或补件的任务。 |
| [#16](https://github.com/goplus/rescratch/issues/16) | Storage 唯一负责仓库快照与 refs，Sync 写业务映射，Web 聚合并读取固定快照。 |
| [#10](https://github.com/goplus/rescratch/pull/10) · [#17](https://github.com/goplus/rescratch/pull/17) | 以现有十四张表和行模型为基础，明确复用与调整。 |
| [#18](https://github.com/goplus/rescratch/issues/18) · [#19](https://github.com/goplus/rescratch/pull/19/files) | 保留 Web/CLI 的版本选择、历史详情、缺件、原件与流式 ZIP 契约。 |

## 2. Discover → Sync

运行入口用固定清单在同一事务初始化运行及逐项记录，清单原始字节的摘要写入 `collection_runs.config_sha256`。Discover 按缓存容量领取任务，校验上游元数据并交接需要 Sync 的项目。交接用有界队列，PostgreSQL 中的 `(run_id, project_id)` 行负责持久化进度。批次只是分派单位，每个项目独立结算。Discover 可直接结算已确认不可访问、检查失败或完整未变化的项目，Discover 和 Sync 共用同一个业务提交函数。 [#13](https://github.com/goplus/rescratch/pull/13) · [#14](https://github.com/goplus/rescratch/issues/14) · [#15](https://github.com/goplus/rescratch/pull/15/files)

```go
type SyncTask struct {
    RunID     RunID
    ProjectID ProjectID
    Metadata  *CheckedScratchMetadata
}

type SyncResult struct {
    RunID         RunID
    ProjectID     ProjectID
    Status        ResultStatus
    ObservationID *ObservationID
    VersionID     *SourceVersionID
    ArchiveCommit *CommitID
    MissingAssets []MissingAsset
    ErrorCode     *ErrorCode
}

type Sync interface {
    SubmitBatch(ctx context.Context, runID RunID, projectIDs []ProjectID,
        metadata map[ProjectID]CheckedScratchMetadata) (BatchReceipt, error)
    GetResult(ctx context.Context, runID RunID, projectID ProjectID) (SyncResult, error)
}
```

- 批次载荷沿用 `{ run_id, project_ids }`。`Metadata` 是可选的同进程值，含已验证的公开元数据、`observedAt` 和短期令牌。只能立即复用。只收到 ID、重启后尚无归档计划，或需刷新令牌时，重新请求元数据，重新检查公开性并读取最新已验证基线。一次接受的元数据及其接收时间一起使用，提交时间单独记录。令牌仅在内存中传递。
- 每批最多 100 个不同的正整数 ID，均须属于本轮且已领取或已结算。回执 `BatchReceipt` 包含 `runId` 和 `projectIds`，表示这些项目已被接收、正在执行或已有终态。无效批次整体拒绝。容量不足整批返回 `SYNC_BUSY`，Discover 暂停领取并重试原批次。队列按任务键去重。输入顺序不保证完成顺序，Worker 数量由 Sync 配置控制。
- Worker 内部调用 `SyncProject(ctx, task)`。已终态的任务返回原持久化结果。业务失败用 `Status=failed` 和稳定原因码表达。未完成持久化的执行错误以 Go error 返回，保留已领取状态以便恢复。`GetResult` 查询持久化状态，可返回 `pending` 或 `collecting`，未知任务返回 `TASK_NOT_FOUND`。M1 管理端通过 #19 的运行结果 GET 查询。独立部署 Discover 时，批次可映射为私有 `POST /internal/v1/sync/runs/{runId}/batches`，请求仅传 `{"projectIds":[1001,1002]}`，成功返回 `202`，拥塞返回 `503 SYNC_BUSY`，未知轮次或项目返回 `404 TASK_NOT_FOUND`，未领取任务返回 `409 TASK_NOT_CLAIMED`。 [#15](https://github.com/goplus/rescratch/pull/15/files) · [#19](https://github.com/goplus/rescratch/pull/19/files)
- 下载内容前须取得 ID 匹配、`public=true` 的有效响应。明确非公开或元数据 404 记 `inaccessible`，已有作品记 `gone` 并保留归档。无法确认公开性记 `failed/PUBLIC_STATUS_UNCONFIRMED`。项目文件 403 可刷新令牌一次，刷新后仍公开且文件仍返回 403 时记 `failed/PROJECT_FILE_FORBIDDEN`。
- 首采、水位为空或变化、已归档源码不可用时获取原件并计算原始字节的 SHA-256。相同水位且源码可复用时，按已归档引用补当前缺件或按需补缩略图。完整且对象可复用时，只请求元数据。所有上游尝试共用限速入口并逐请求审计，重试遵循基线策略及 `Retry-After`，审计移除令牌。 [#4](https://github.com/goplus/rescratch/issues/4) · [#15](https://github.com/goplus/rescratch/pull/15/files)

| 状态 | 结算条件 |
| --- | --- |
| `complete` | 已验证原件和全部要求的外部素材可用，所需缩略图归档成功或可复用。 |
| `partial` | 已验证原件可用，缺件已通过主、备用来源及限定重试确认，所需缩略图归档成功或可复用。记录引用和原因。 |
| `inaccessible` | 元数据 404 或匹配项目明确非公开。已有归档仍可读。 |
| `failed` | 公开性不明、原件失败、未能确认素材缺失或所需缩略图未能归档等。保留具体原因。 |

采用 #15 的 `THUMBNAIL_UNAVAILABLE` 轮次口径，独立计算文件快照完整性。源码已核验且已写入业务映射时，即使本轮缺件或缩略图失败，也可推进对应的 `verified_modified_at`。源码失败、映射未提交或迟到观察早于当前有效源码观察时保留当前水位。素材必须在拼 URL 或使用文件名之前校验 `md5ext` 完整匹配 `^[a-f0-9]{32}[.][a-z0-9]{1,16}$`，并核验下载字节 MD5。非法引用提交 `failed/INVALID_ASSET_REFERENCE`。网络或 Kodo 故障按故障记，只有已核实的上游缺件才可登记 `partial`。当已有可信源码但素材状态无法确认时，只登记失败观察，保留该源码为待重试对象，待可形成可信快照时再提交源码映射和水位。 [#10](https://github.com/goplus/rescratch/pull/10) · [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#15](https://github.com/goplus/rescratch/pull/15/files) · [#16 §7](https://github.com/goplus/rescratch/issues/16)

## 3. Sync → Storage

一个 Scratch 作品映射到一个稳定的 `repoId`，由 Sync 保存映射。Storage 只处理仓库 ID、相对路径、普通文件字节、快照和引用。每个仓库有一个 `refs/heads/main`，由其业务写入方更新。目录由文件路径隐式形成。首版提交采用**全量文件清单、只上传缺少的对象**。替换文件时同路径引用新对象，删除文件时从新清单省略。旧提交可继续访问原清单。

| Go 操作 | 私有 HTTP 映射（独立 Sync 时启用） | 契约 |
| --- | --- | --- |
| `EnsureRepo(repoID)` | `PUT /internal/v1/repos/{repoId}` | 调用方提供稳定仓库 ID，创建或返回原仓库。读写权限按服务身份和仓库校验。 |
| `FindMissingObjects(repoID, objects)` | `POST /internal/v1/repos/{repoId}/objects/check` | 请求 `{"objects":[{"sha256":"…","size":2048}]}`，返回 `{"missing":["…"]}`。包含已登记但不可用、需要补写的对象。可以为仓库授权复用已有对象时，由 Storage 建立仓库引用。 |
| `PutObject(repoID, digest, size, reader)` | `PUT /internal/v1/repos/{repoId}/objects/{sha256}` | 二进制流，`Content-Length` 必填。校验大小和字节摘要后发布对象并登记仓库访问权。重复上传复用已核验对象。 |
| `GetRef(repoID, ref)` | `GET /internal/v1/repos/{repoId}/refs/heads/main` | 返回 `commitId`，新仓库返回 `null`。 |
| `CommitSnapshot(repoID, operationID, request)` | `PUT /internal/v1/repos/{repoId}/operations/{operationId}` | 验证全量清单，原子写快照、回执和适用的 ref 更新。成功返回 200 和固定回执。 |
| `GetOperation(repoID, operationID)` | `GET /internal/v1/repos/{repoId}/operations/{operationId}` | 查询持久回执。没有已提交回执时返回 `OPERATION_NOT_FOUND`。 |
| `GetSnapshot(repoID, commitID)` | `GET /internal/v1/repos/{repoId}/commits/{commitId}` | 返回父提交、固定文件清单和 tree 摘要，清单包含路径、对象摘要和大小。 |
| `OpenFile(repoID, commitID, path)` | `GET /internal/v1/repos/{repoId}/commits/{commitId}/file?path=...` | 流式读取该提交所引用原始字节，按提交和路径授权与查找。 |

```json
{
  "parentCommitId": "c-001",
  "updateRef": {"name": "refs/heads/main", "expectedCommitId": "c-001"},
  "files": [
    {"path": "project.json", "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "size": 2048}
  ]
}
```

- 首次发布时 `parentCommitId` 和 `expectedCommitId` 都为 `null`，表示期望 ref 为空。更新 main 时，父提交必须等于预期旧提交。记录迟到快照时省略 `updateRef`，父提交可选取已知的历史前驱，无前驱用 `null`。写入非 ref 快照也保存提交和回执，可经固定 ID 访问。
- 文件使用 UTF-8 相对 POSIX 路径，按路径字节序排序。拒绝绝对路径、空段、`.`、`..`、反斜线、NUL、控制字符、重复路径、文件与目录前缀冲突及 Git 保留的 `.git` 路径段。接收端核验仓库权限、对象引用、大小和摘要。只允许普通文件，统一文件模式。对象请求直接流式处理，清单只带引用。
- 回执含 `operationId, commitId, treeDigest, ref, previousCommitId`，后两项可空。相同 `(repoId, operationId)` 和相同规范请求返回原回执，即使 ref 此后已移动。相同 operationId 携带不同规范请求返回冲突。不同 operationId 可以提交同树，例如 A → B → A 或独立归档迟到观察。提交 ID 由 Storage 分配并随回执固定。tree 摘要取按路径排序的 `files` 数组的紧凑 UTF-8 JSON 字节，字段顺序固定为 `path, sha256, size`，摘要算法为 SHA-256。两者独立于原始源码 SHA-256 和未来 Git OID。
- Storage 对仓库内写入和 ref CAS 使用 PostgreSQL 短事务。先查已有回执，再检查 ref 条件。CAS 失败时整个提交事务回滚。先校验对象再入事务，避免持有数据库事务传输大对象。永久保留可访问历史提交的对象，孤儿回收须排除已引用对象及执行中计划。

| HTTP | 稳定错误码 | 处置 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT`、`OBJECT_HASH_MISMATCH` | 修正参数或重新取得正确字节。 |
| 401 / 403 | `UNAUTHENTICATED` / `FORBIDDEN` | 私有 HTTPS 入口校验服务凭据及仓库权限。 |
| 404 | `REPO_NOT_FOUND`、`COMMIT_NOT_FOUND`、`FILE_NOT_FOUND`、`OPERATION_NOT_FOUND` | 区分仓库、提交、路径及回执。 |
| 409 | `OBJECT_REQUIRED`、`REF_CONFLICT`、`OPERATION_MISMATCH` | 缺对象可补齐并重放原请求。冲突回传当前 ref 值。同键异参停止并查错。 |
| 503 | `STORAGE_UNAVAILABLE` | 包括已登记对象物理丢失或暂时不可读，重试或按摘要修复。 |

## 4. 写入顺序和恢复

1. **准备文件。** Sync 检查任务有无终态或待提交计划。新任务确认公开性、取得所需数据，经 Storage 核验并上传缺少的对象。Scratch 适配器产生目录清单。缩略图及脱敏元数据走业务对象路径。项目级串行化覆盖计划准备和落库，其他作品独立运行。
2. **保存计划。** 在业务 PG 以 `(run_id, project_id)` 持久化脱敏观察、确认的缺件、对象引用、决定同步动作的时间和水位、固定仓库请求及 `operationId`。`operationId` 由任务键和持久化的计划代次组成。同一次尝试的网络重试及重启沿用同一代次。无需生成文件提交的观察可直接进行第 4 步。
3. **提交快照。** Sync 读取或重放 Storage 回执。Storage 可能比业务层先看到新提交。业务层准备完成前，Web 继续从已提交业务映射获取旧版本，禁止用 Storage main 当作 Scratch 当前版本。超时或回包丢失先查询回执，再按原请求重放。明确返回 `REF_CONFLICT` 且无回执时停止自动推送，核对仓库写入方和业务映射后才以新计划代次重算，禁止覆盖当前 ref。
4. **发布业务映射。** 事务内检查已有终态，登记 `repoId/commitId`、观察、业务历史、原件及素材引用映射、当轮缺件、适用的水位和终态，同时结清计划。已提交的 Storage 结果即使跨进程返回后本地事务失败，也能通过原计划恢复。Kodo 和 PG 分别提交。

重启先按 #14 确认旧采集进程已退出并取得同一运行锁，再校验原清单并恢复原轮次。未结算的 `collecting` 可重回 `pending`，有计划的任务优先恢复计划。未持久化计划时重新确认公开性及当前上游版本，对象按摘要复用。已落地终态的任务不再发请求。网络传输中的快照仍处于准备或执行中状态。 [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#15](https://github.com/goplus/rescratch/pull/15/files) · [#16 §7](https://github.com/goplus/rescratch/issues/16)

## 5. 版本、数据归属和读取

| 身份 | 规则 |
| --- | --- |
| `projectId` / `repoId` | 前者为 Scratch 身份，后者为稳定的通用仓库身份。 |
| `versionId` | 原始源码字节 SHA-256，业务表以 `(projectId, versionId)` 定位。 |
| `historyId` | 一次源码切换事件，关联触发观察及当时快照。 |
| `commitId` | Storage 快照身份，包含文件树与父提交关系。Web 固定此 ID 读取。 |
| `operationId` | 仓库内一次归档操作，用于恢复固定回执。 |

Sync 生成的树保存原件与当次可用的外部素材。JSON 原件用 `project.json`，SB2 ZIP 用 `project.sb2`，Scratch 1.4 用 `project.sb`，未知格式用 `project.bin`。素材以经校验的 `md5ext` 命名。保留原件字节及内嵌资源。业务侧保存属性、指标、缩略图、脱敏元数据和缺件原因。Web 导出再按 #19 拼入 `source/project.json` 和 `source/version.json`，使用 `layoutVersion: 1`。 [#16 §6–9](https://github.com/goplus/rescratch/issues/16) · [#19 §4.2](https://github.com/goplus/rescratch/pull/19/files)

Storage PG 保存仓库、对象索引、提交、清单、refs、回执。通用对象按原始字节 SHA-256 在 Kodo 内容寻址。素材下载时另外校验 Scratch MD5，业务素材表保留 `md5ext` 与 MD5 查找关系，映射到同一 Storage 对象。适配层可注册已有且复核通过的 MD5 Kodo 对象为该 SHA-256 对象的唯一物理位置，避免重新上传。新写素材的物理键待定，可沿用 MD5 物理键并建立 SHA-256 索引，或统一采用 SHA-256 物理键。缩略图和脱敏快照仍由业务层按摘要归档。未来 Git 适配基于同一固定文件清单生成 Git 对象和 pack，可缓存派生数据。 [#4](https://github.com/goplus/rescratch/issues/4) · [#14](https://github.com/goplus/rescratch/issues/14#issuecomment-7189345362) · [#16 §5–6](https://github.com/goplus/rescratch/issues/16)

| 现有十四张表 | 处理 |
| --- | --- |
| `collection_runs`、`collection_run_results`、`request_attempts`、`crawl_state` | 复用运行、逐项结果、请求审计和源码水位。 |
| `project_attribute_history`、`project_metric_history`、`raw_metadata_snapshots` | 复用，分别保存元数据与指标历史。 |
| `projects`、`project_versions`、`observations`、`version_history` | 保留原业务身份。增加项目仓库映射、版本当前可用提交和观察对应固定提交。历史事件经触发观察定位归档。 |
| `blobs`、`assets`、`project_version_assets` | 业务 blobs 负责缩略图和脱敏元数据。源码、素材引用改用 Storage 对象或快照映射。保留素材引用、查找和缺件诊断。 |
| 新增 | 通用 Storage 表及 Sync 待提交计划。同步更新对应的 Go 行模型与 DDL。 |

| 场景 | Storage 和业务的变化 |
| --- | --- |
| 正常 A → B → A | 复用 A 的对象和文件树，两份源码内容，三次提交，三次业务切换。最后一条用 `content_reverted`。 |
| 同源码补件 | 新快照增加已校验文件，当前源码适用时推进 main。补齐非当前版本时保存固定提交并更新该版本可用映射。没有源码切换，旧观察及旧轮次缺件保留。 |
| 仅指标变化，或 modified 变化但原件和素材集合一致 | 更新适用观察、属性、指标和水位，沿用原文件提交。指标仅在数值变化时新增历史。 |
| 迟到源码观察 | 保存固定历史快照，按 `(observedAt, observationId)` 重算受影响的业务切换。仍构成切换的观察沿用 `historyId`，已被合并的事件保留历史详情并退出切换列表。保持当前版本、main 和水位。已有版本的可用提交仅在新清单保留此前已验证可用的所有文件时推进。业务 `~N` 遍历源码切换，按 UTC 日期查询返回当天全部切换。 |
| 内容对象丢失 | 文件读取报存储错误，按原摘要核验和修复。物理恢复同一字节允许复用原提交。 |

Web 每次读先在同一 PG 视图固定业务版本、Storage commit、选用的元数据及缺件清单，再读取对应提交，经仓库快照同一版本输出文件。普通 `versions/{versionId}/export` 使用该源码版本当前可用的提交，历史详情读取触发事件的观察与当轮缺件。缺件默认 409，显式允许时导出带缺件说明的 ZIP。弱 ETag 基于固定导出清单、布局、内容标识及缺件说明，补件后持旧 ETag 得到新 ZIP。304 判定不读对象正文。原件 ETag 仍基于源码 SHA-256。 [#16 §8–9](https://github.com/goplus/rescratch/issues/16) · [#18](https://github.com/goplus/rescratch/issues/18) · [#19](https://github.com/goplus/rescratch/pull/19/files)

## 6. Git 协议包装

本 Spec 的仓库接口借用 Git 的对象、tree、commit 和 ref 语义。缺对象协商、二进制上传和 CAS 的 HTTP 载荷由 Rescratch 定义。标准 Git 兼容通过同一 Storage 上的独立 Smart HTTP 适配提供。首个兼容范围为只读 `ls-remote`、`clone`、`fetch` 和 `checkout`。是否纳入 M1 仍待确定。 [#16 §5、§10](https://github.com/goplus/rescratch/issues/16) · [xgit-server Sync 设计](https://github.com/go-wyvern/xgit-server/blob/42e3e13d9597ef170c2ae81fee75f03ee075abc4/docs/sync.md)

- 只读适配使用 `GET /git/{repoId}.git/info/refs?service=git-upload-pack` 和 `POST /git/{repoId}.git/git-upload-pack`，用标准 Git 引用发现和二进制协商。实现阶段确定支持的 Git 协议版本、对象哈希格式、固定作者及提交元信息，保持 Storage commit 到 Git OID 的稳定映射。对 Scratch 镜像只发布已有业务映射的快照，避免先看到准备中的 Storage 提交。迟到快照是否通过命名引用发布由 Git 兼容范围决定。
- 标准 push 另行定义 `git-receive-pack`、仓库 ACL、对象校验、快进及 ref 白名单。若纳入首版，受限写入必须经过统一 Storage 提交逻辑，并使用独立测试仓库验收。Scratch 镜像的 main 继续由 Sync 写入。 [Git HTTP 协议](https://git-scm.com/docs/gitprotocol-http) · [xgit-server 设计](https://github.com/go-wyvern/xgit-server/blob/42e3e13d9597ef170c2ae81fee75f03ee075abc4/docs/xgit-server.md)

## 7. 验收标准

| 验收场景 | 可判定结果 |
| --- | --- |
| 通用文件树归档 | 用非 Scratch 的嵌套目录、文本及二进制文件提交两次，验证对象协商、替换、删除、CAS 冲突及按旧提交读原字节。Go 和私有 HTTP 接口运行同一组契约用例。 |
| 批次交接 | 用不同完成顺序的 Worker 跑两个批次。容量不足时重试原批次，重复交接和重启不重复结算，执行并发受 Worker 数量约束。 |
| 跨失败点恢复 | 分别在上传后、计划持久化后、Storage 事务提交后、业务事务提交后中断；重启沿原轮次，每项只结算一次。模拟回执丢失、同键异参及 ref 推进后对原操作重放。 |
| 业务时间与版本 | 验证 A → B → A、相同原件但 modified 变化、仅指标变化、迟到观察、源码失败后同水位重试。依次入库 X、B、A，且观察顺序为 X、A、B。查询 A 与 B 之间的时点应得到 A，当前版本仍为 B。 |
| 缺件及并发读取 | 部分缺件时默认 409。允许缺件可导出并有清单。补齐后持旧弱 ETag 得到 200 和新包，旧轮次仍显示缺件。并发发布时旧下载只读固定清单。模拟对象物理丢失和修复。 |
| 固定清单两轮 | 单机跑同一份 1,000 个 ID，两轮的四种终态分别合计 1,000。完整未变作品只发一次元数据请求。按 #4 统计取得率与完整导出率，离线重放使用原任务标识。 |
| 标准 Git（若纳入） | 用真实客户端验证 `ls-remote`、`clone`、`fetch`、`checkout` 的固定树与权限，受限 push 单独验证。 |

先用通用文件树验收 Storage 读写与回执，再用离线 Scratch 样本验收任务恢复和 Web 映射，最后按 #4 跑正式样本及下游 `sb2xbp` 联调。可靠 changes 仍需有序持久发布设计，不能以最大 `historyId` 代替发布游标。 [#4](https://github.com/goplus/rescratch/issues/4) · [#16 §10](https://github.com/goplus/rescratch/issues/16)
