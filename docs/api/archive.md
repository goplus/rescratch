# 私有归档接口

> 本文保留旧仓库协议供迁移核对。当前服务的作品发布、元数据和下载以[作品归档接入指南](archive-integration.md)为准。

## 本地存储

archive 使用 `rescratch_git` 连接 PostgreSQL，默认监听 `127.0.0.1:8092`。先完成[数据库迁移和授权](../采集与归档数据库迁移.md)。第三方发布作品的完整示例见[对外接入指南](archive-integration.md)。

回环入口使用 HTTP，下例只启动归档接口。公网反向代理须排除 `/internal/`。客户端接受显式配置的 HTTP/HTTPS 地址，不自动降级。跨机器推荐由网关或内部 CA 提供 HTTPS；选择明文 HTTP 时，部署方须通过受控网络或加密隧道保护链路，防止 Bearer 令牌和数据被窃听。私有入口仅向调用方开放。

复制 [YAML 示例](../../config/rescratch-archive.example.yaml) 为 `config/rescratch-archive.local.yaml`，设置 `database.user: rescratch_git`、`storage.driver: local` 和与数据库配套的 `storage.local.dir`。需要操作普通仓库或导入作品时，把允许的仓库 ID 写入顶层 `repositories` 数组。

```powershell
go run ./cmd/rescratch-archive -config config/rescratch-archive.local.yaml
```

只发布编号作品时，`repositories` 可留空。持有发布令牌的程序可归档新发现的作品。普通仓库操作按名单授权。

| 使用服务令牌访问的仓库 | 允许的操作 |
| --- | --- |
| `repositories` 中明确列出的仓库 | 沿用原权限，包括通用快照提交 |
| 名单外形如 `scratch-12345` 的作品仓库 | 查询作品状态、建仓、检查和读写对象，通过 Catalog 发布和查询回执 |

作品编号采用正的 64 位整数的标准十进制写法，例如 `scratch-01` 不属于这个范围。向名单外的作品仓库直接提交通用快照会返回 `403 PERMISSION_DENIED`。可选导入令牌仍按显式名单授权。对象查重只从当前令牌可读取的仓库复用已验证的文件。

## Kodo 存储

应用相同的 PostgreSQL 迁移，使用和目标 Bucket 及前缀配套的数据库。已有本地对象需要迁移字节后才能切换后端。`access_key_env` 和 `secret_key_env` 指定提供 Kodo 凭据的环境变量名称，`auth.publisher_token_env` 指定私有 API 令牌的环境变量名称。

```yaml
storage:
  driver: kodo
  kodo:
    bucket: xscratch
    region: na0
    prefix: "<经确认的对象前缀>"
    access_key_env: QINIU_ACCESS_KEY
    secret_key_env: QINIU_SECRET_KEY
```

对象前缀由字母、数字、连字符、下划线和分隔符 `/` 组成。上传凭证限定到单个对象键，并允许按原摘要修复。协商读取 Kodo 对象元信息，下载通过 SDK 签名的源站地址。归档前缀应保留历史对象，参见 M1 规格的保留规则。

已有仓库引用且已验证的旧素材可直接按原 MD5 查询和发布。新对象用 SHA-256 建索引；对象缺失时，可向对应的 SHA-256 地址补传原字节。

## 路由

请求携带 `Authorization: Bearer <service-token>`。通用仓库提交使用 `RESCRATCH_STORAGE_TOKEN`；导入令牌调用 `PUT .../operations/{operationId}` 返回 `403 PERMISSION_DENIED`。导入方通过[归档成果交接](#归档成果交接)发布作品。当同一令牌有权读写两个仓库时，目标仓库可通过对象协商复用源仓库的已验证对象。

| 方法和路径 | 行为 |
| --- | --- |
| `PUT /internal/v1/repos/{repoId}` | 首次创建返回 `201`，已存在返回 `200`，响应含 `repoId` |
| `POST .../objects/check` | 提交最多 256 项的 `objects` 数组，按 `sha256` 或 `md5` 查询，返回 `available` 和 `missing`。更多对象需拆批，超限返回 `400 INVALID_ARGUMENT` |
| `POST /internal/v1/repos/uploads/prepare` | 跨仓批量申请直传，每项指定 `repo`，每批 1 至 64 项 |
| `POST /internal/v1/repos/uploads/complete` | 跨仓批量确认，每项指定 `repo` 和 `id`，结果按输入顺序返回 |
| `POST .../objects/prepare` | [申请直传](archive-integration.md#素材与源码直传)，返回复用结果、单键凭证或原路径指示 |
| `POST .../objects/complete` | 按上传编号确认，逐项核验和登记，重复确认不重复发布 |
| `PUT .../objects/{sha256}` | 使用 `application/octet-stream` 和已知长度上传原字节，可用 `X-Content-MD5` 指定素材摘要。首次登记返回 `201`，重复上传及同摘要修复返回 `204` |
| `GET .../objects/{sha256}` | 流式返回该仓库的原始对象 |
| `GET .../refs/heads/main` | 返回当前 `commitId`，空引用返回 `null` |
| `PUT .../operations/{operationId}` | 以全量清单提交快照，首次提交返回 `201`，原请求重放返回 `200` |
| `GET .../commits/{commitId}/files` | 按路径字节序返回固定快照的文件清单 |
| `GET .../commits/{commitId}/file?path=...` | 按查询参数中 URL 编码的相对路径流式返回固定快照里的文件 |

上传时同时校验指定的 MD5 和路径中的 SHA-256，验证成功后登记到 `blob_digests`。同一 MD5 对应多个可见 SHA-256 时返回缺失，由调用方重新提供原字节。

对象上传正文和下载使用 30 秒空闲超时，持续有进度时可超过该总时长。上传正文校验结束后，后端写入和索引登记最多等待 5 分钟。

JSON 路由为数据库和对象后端操作设置 10 秒请求期限，超时返回 `503 STORAGE_UNAVAILABLE`。对象协商遇到确认缺失或长度不符的对象时，继续查找可用候选。无可用候选时，该项返回 `missing`，可按原摘要补传。后端检查失败时返回 `503 STORAGE_UNAVAILABLE`。

协商或下载确认物理对象缺失或长度不符后会更新共享对象索引。下载返回 `503 STORAGE_UNAVAILABLE`，补传完成前的新快照提交返回 `409 OBJECT_REQUIRED`。下载遇到后端超时等暂态错误时保留原索引状态。重复上传会校验请求正文，并核对已验证归档的字节长度和 SHA-256，匹配时直接返回 `204`。归档缺失、长度不符或摘要不符时，用通过校验的正文覆盖原对象键，修复成功后返回 `204`。

JSON 请求使用 `Content-Type: application/json`。首次创建空快照时，请求体可使用以下内容。

```json
{"mode":"main","expectedHead":null,"files":[]}
```

`main` 模式必须传 `expectedHead`，可显式传 `null` 表示期望空引用，禁止传 `parentCommitId`。`detached` 模式必须传 `parentCommitId`，可显式传 `null` 创建无父提交，禁止传 `expectedHead`。每个 `files` 条目都必须传 `size`。

提交回执包含 `operationId`、`commitId`、`treeDigest`、`ref` 和 `previousCommitId`。可在 `main` 前移后继续按旧 `commitId` 读取。

请求可携带 `message` 字符串记录提交说明。用同一操作编号重试时，说明和文件清单都须与原请求一致。

## 在终端操作普通仓库

CLI 默认连接 `http://127.0.0.1:8092`。可通过 `--git-url` 或 `RESCRATCH_GIT_URL` 指定私有 HTTP/HTTPS 地址。配置了 `RESCRATCH_READ_TOKEN` 时，读取命令优先使用它。建仓和推送使用 `RESCRATCH_STORAGE_TOKEN`。

运行 `go install ./cmd/rescratch` 安装命令，并在环境中设置 `RESCRATCH_STORAGE_TOKEN`。以下示例假定 `demo` 已加入服务的仓库白名单。在空工作目录执行：

```sh
rescratch repo create demo
rescratch init --repo demo
echo hello > hello.txt
rescratch status
rescratch push -m "first revision"
rescratch ls
rescratch repo cat hello.txt
```

`push` 输出提交编号。换一个空目录，执行 `rescratch init --repo demo` 即可取回已有文件并记录当前提交。工作区里的同名文件内容不同时，初始化会报告冲突。后续用 `rescratch pull` 同步远端更新。用 `rescratch repo cat hello.txt --commit <提交编号>` 读取当时的内容。这些命令只访问 Storage 的仓库接口。

## 归档成果交接

使用 `rescratch_git` 数据库账号启动私有接口。[账号配置与验证](../采集与归档数据库迁移.md)

进程监听回环地址，跨机调用由私有代理或隧道转发，按本页的链路保护要求配置 HTTP/HTTPS。`RESCRATCH_STORAGE_TOKEN` 对应发布方 `sync`，供 Sync 和普通仓库命令共用。可选的 `RESCRATCH_IMPORT_TOKEN` 对应发布方 `scratch-import`，须与前者不同，回执按发布方隔离。导入方只能访问 `repositories` 列出的仓库，可建仓、读写对象、读取快照，通过成果发布接口更新作品。

`RESCRATCH_READ_TOKEN` 是独立读令牌，可查询状态、下载对象、读取 `sync` 发布方的回执。读令牌与其他已配置令牌必须不同。发布客户端也可使用发布令牌读取。生产 Web 进程必须单独配置读令牌。

Sync 可以直接查询任何合法作品 ID 的归档状态。作品尚未收录时返回 `exists=false`，需要保存文件时再建仓。

```sh
go run ./cmd/rescratch-archive -config config/rescratch-archive.local.yaml
```

所有请求携带 `Authorization: Bearer <服务令牌>`。下表路径相对于 `/internal/v1/catalog/projects/{projectId}`，作品 ID 使用十进制正整数。

| 方法和路径 | 结果 |
| --- | --- |
| GET `/sync-state?view=repo` | 沿用完整状态查询的权限和错误码。200 仅返回 `projectId`、`repoId`，未收录也返回目标仓库 ID。只查作品与仓库的绑定，跳过 HEAD、版本、文件和附件。 |
| GET `/sync-state` | 在同一数据库读视图中返回 `repoId`、`headCommitId`、作品版本及其 `upstreamModifiedAt`、文件和附件引用。未收录返回 200、`exists=false` 及目标 `repoId`。调用方按返回的仓库 ID 上传对象。 |
| PUT `/publications/{publicationId}` | 首次接受返回 201。相同发布方以原编号重放返回 200 和原回执；同键异参返回 409 `PUBLICATION_MISMATCH`。 |
| GET `/publications/{publicationId}` | 返回该发布方的固定回执。未找到返回 404 `PUBLICATION_NOT_FOUND`。 |

例如，首次确认作品无法访问时，可提交以下 JSON。作品尚未收录且请求未带元数据时，Catalog 只生成回执，`observationId` 为 `null`。首次采集无法确认公开状态、以 `failed/PUBLIC_STATUS_UNCONFIRMED` 发布时也遵循这条规则。

```json
{"observedAt":"2026-12-04T02:00:00Z","repoId":"scratch-382035329","result":"gone","collectionStatus":"inaccessible"}
```

已收录作品的源码已保存但素材未能确认时，请求只记录错误观察。下面这次发布没有 `source`，回执中的版本和提交均为 `null`。

```json
{"observedAt":"2026-12-06T12:09:37Z","repoId":"scratch-638739531","result":"error","collectionStatus":"failed","errorCode":"ASSET_UNCONFIRMED"}
```

```json
{"projectId":638739531,"publicationId":"895d0f73-dc1e-4f62-b9d5-20b478222a83","repoId":"scratch-638739531",
 "observationId":1559,"versionId":null,"commitId":null,"historyId":null,"collectionStatus":"failed",
 "filesComplete":null,"missingAssets":[],"sourceObservedAt":null,"sourceModifiedAt":null,"publishedAt":"2026-12-06T12:10:04Z"}
```

回执的 `versionId` 与 `commitId` 跟着请求走：请求含 `source` 时两者必填，请求不含 `source` 时两者为 `null`。Sync 按请求本身是否含 `source` 选择校验规则。

有源码时，先向作品仓库上传对象，再提交脱敏元数据、源码、全部素材引用及快照。`snapshot.kind=replace` 携带完整文件清单，`expectedHead` 取本次查询的 `headCommitId`，空仓库取 `null`。复用快照用 `kind=reuse` 和固定的 `commitId`。同一源码版本再次发布时须包含此前登记的全部素材，包括仍然缺失的素材。漏传返回 400 `INVALID_ARGUMENT`。Catalog 在发布事务中调用 Storage 核对对象和提交快照。快照、主线更新、作品记录、历史和回执要么全部提交，要么一起回滚。回执包含作品 ID、观察 ID、源码版本、固定提交、文件完整性、缺件和已发布源码观察。[完整请求样例与字段说明](https://github.com/goplus/rescratch/issues/52)

缩略图接受 PNG、JPEG、GIF、WebP 和 SVG。四种栅格格式的画布最多 4,194,304 像素、单边最多 4096 像素，包含 960×720 和 1793×1346 动画 WebP；PNG/JPEG/GIF 完整解码校验，WebP 只校验容器头和画布。SVG 最多 2 MiB，须为 SVG 命名空间的单个根元素及完整 XML，拒绝 DTD、重复属性及 XML 声明以外的处理指令；只做结构校验，不清洗脚本等内容。SVG 宽、高分别优先读取数字或 `px` 的 `width`、`height`，仅对未知轴回退到 `viewBox` 的对应尺寸，仍未知的轴记为零且不拒绝归档。这些值是解析结果，不代表浏览器渲染尺寸。识别为图片但无法解析的容器保留原始字节；SVG 和这些未知容器在业务 API、独立内容域都只能作为二进制附件下载。已知格式损坏、超出上述限制或其他非图片内容返回 400 `INVALID_ARGUMENT`。所有缩略图仍受附件 16 MiB 的总字节上限约束。

对象尚未上传、已确认缺失或需重新上传时返回 409 `OBJECT_REQUIRED`，仓库头变化返回 409 `REF_CONFLICT`。无效参数返回 400，令牌无效返回 401，仓库超出该令牌的授权范围返回 403。发生超时或 503 时，保留原编号与请求内容，查询回执或重放。

### 从本地导入作品

设置 `RESCRATCH_GIT_URL` 和 `RESCRATCH_IMPORT_TOKEN`，将上述发布请求保存在 `publication.json`。有源码或素材时，按各文件的 SHA-256 命名原件并放入同一目录。导入命令查重、上传所需对象、提交作品并输出回执。该操作可以在 Sync 停机时执行。

```sh
rescratch import 382035329 --publication publication.json --publication-id local-import-001 --objects ./objects
```

对象均已登记时可以省略 `--objects`。重试使用相同编号和同一份 JSON，直接导入的回执与历史没有采集轮次。

## 错误响应

归档内核只依赖标准库和 `api/archivebase` 的枚举。私有 HTTP 层负责授权、请求转换及错误码映射，调用方通过 `api/archive` 读取服务响应。

错误正文含 `code`、`message`、`requestId`。引用竞争时另有 `details.currentHead`。本地对象丢失时可通过同一摘要重新上传来修复。[完整契约](../M1%20Sync%20与%20Storage%20Spec.md#3-sync--storage)

认证失败返回 401 `UNAUTHENTICATED`，仓库授权失败返回 403 `PERMISSION_DENIED`。响应头 `X-Request-ID` 与正文中的 `requestId` 相同。

| 领域错误 | HTTP | 错误码 | details |
| --- | --- | --- | --- |
| `ErrInvalidArgument` | 400 | `INVALID_ARGUMENT` | — |
| `ErrHashMismatch` | 400 | `OBJECT_HASH_MISMATCH` | — |
| `ErrRepoAbsent` | 404 | `REPO_NOT_FOUND` | — |
| `ErrObjectAbsent` | 404 | `OBJECT_NOT_FOUND` | — |
| `ErrCommitAbsent` | 404 | `COMMIT_NOT_FOUND` | — |
| `ErrFileAbsent` | 404 | `FILE_NOT_FOUND` | — |
| `ErrObjectRequired` | 409 | `OBJECT_REQUIRED` | — |
| `ErrOperationMismatch` | 409 | `OPERATION_MISMATCH` | — |
| `ErrStaleHead` | 409 | `REF_CONFLICT` | `currentHead` |
| `ErrPublicationMismatch` | 409 | `PUBLICATION_MISMATCH` | — |
| `ErrPublicationAbsent` | 404 | `PUBLICATION_NOT_FOUND` | — |
| `ErrUnavailable` / `ErrObjectUnverified` | 503 | `STORAGE_UNAVAILABLE` | — |
| 其他错误 | 500 | `INTERNAL_ERROR` | — |

## 历史指标批量读取

`POST /internal/v1/catalog/metrics/batch-read` 使用 Archive 只读令牌读取最多 100 个作品在指定时间窗口内的历史指标。请求必须提供 `from`、`to`、`fields`、`limit` 和 `projectIds`，`fields` 当前固定为 `views`、`loves`、`favorites`，`limit` 范围为 1 至 500，时间窗口最长 90 天。响应按观察时间和观察 ID升序返回，每页最多 500 条。

```json
{
  "projectIds": [100, 101],
  "from": "2026-01-01T00:00:00Z",
  "to": "2026-01-31T00:00:00Z",
  "fields": ["views", "loves", "favorites"],
  "limit": 500
}
```

响应中的 `ok` 项带有 `samples`，`no_samples` 表示作品存在但窗口内没有指标，`unavailable` 表示作品不存在或已下架。返回 `nextCursor` 时，将它原样放入下一次请求的 `cursor`。只读令牌允许访问这一条 POST 读取接口，其他写接口仍被拒绝。
## 作者和评论

作品发布后，Sync 可独立调用下列接口。以下接口只接受 Sync 发布令牌，使用 JSON 请求体。读取令牌和导入令牌返回 403。非法作品或关联返回 400 `INVALID_ARGUMENT`。头像和评论不会生成作品版本。

| 路由 | 输入与结果 |
| --- | --- |
| `PUT /internal/v1/catalog/projects/{projectId}/author` | `userId` 和 `username` 与公开作品匹配。可选 `avatar` 为 base64 编码的 PNG、JPEG 或 GIF，解码后至多 2 MiB，单边不超过 4096 像素，总像素不超过 4,194,304，须能完整解码。先提交身份，返回 `missingAvatar`。仅在缺图且元数据有合法地址时下载并再次提交头像。 |
| `POST /internal/v1/catalog/projects/{projectId}/comments` | `items` 每页最多 40 条一级评论。返回 `added`、`duplicate`、`skipped`。不检查或写入评论者头像。缺身份、时间或正文的记录跳过，数据库错误回滚当页。 |

见[写入示例](archive-integration.md#补充作者身份和讨论)。

## Executor 的观察与修复

- 归档库应用 `041_archive_metadata.sql` 后，发布端允许 `result` 和 `collectionStatus` 同为 `metadata`。必须提供公开的 `metadata` 及 `metrics`，可选脱敏的 `rawMetadata`，不能提供错误码、源码、快照、素材或封面。回执的 `indexedNew` 表示本次是否创建索引，`observedModifiedAt` 取本次观察的修改时间。不会改动源码版本或清空已有封面。
- `POST /internal/v1/catalog/projects/{projectId}/comments` 的可选 `operationId` 是小写规范 UUID。相同编号和相同页重放首次的 `added/duplicate/skipped`，不同作品或内容返回 409 `OPERATION_MISMATCH`。省略时沿用旧的逐评论去重。
- `GET /internal/v1/catalog/projects/{projectId}/versions/{versionId}/assets/{md5ext}` 查询指定版本的文件。200 返回 `projectId, versionId, md5ext, repoId, commitId`，已登记且校验通过时带 `object: {sha256, size}`。引用不存在返回 404 `FILE_NOT_FOUND`。
- 同一路径的 PUT 只允许采集发布身份，正文如 `{"sha256":"<64 位小写摘要>","size":5}`。服务同时校验仓库对象、文件长度和文件名中的 MD5，成功返回上述凭证。未登记对象返回 409 `OBJECT_REQUIRED`，与现有文件冲突返回 400 `OBJECT_HASH_MISMATCH`。重复修复不会新增观察或快照。
- 只读身份可用 `HEAD /internal/v1/repos/{repoId}/objects/{sha256}` 核对对象和 `Content-Length`。只读身份不能调用可能产生复用记录的 `POST .../objects/check`。见[可执行示例](archive-integration.md#仅检查元数据分页评论和修复素材)。
