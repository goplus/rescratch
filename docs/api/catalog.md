# 归档成果交接

使用 `rescratch_git` 数据库账号启动私有接口。[账号配置与验证](../采集与归档数据库迁移.md)

进程监听回环地址，跨机调用由私有 HTTPS 反向代理转发。`RESCRATCH_STORAGE_TOKEN` 对应发布方 `sync`，供 Sync 和普通仓库命令共用。可选的 `RESCRATCH_IMPORT_TOKEN` 对应发布方 `scratch-import`，须与前者不同，回执按发布方隔离。导入方只能访问 `-storage-repos` 列出的仓库，可建仓、读写对象、读取快照，通过成果发布接口更新作品。

Sync 可以直接查询任何合法作品 ID 的归档状态。作品尚未收录时返回 `exists=false`，需要保存文件时再建仓。

```sh
go run ./cmd/rescratch-server -archive-only -config config/rescratch.local.yaml -storage-dir ./objects
```

所有请求携带 `Authorization: Bearer <服务令牌>`。下表路径相对于 `/internal/v1/catalog/projects/{projectId}`，作品 ID 使用十进制正整数。

| 方法和路径 | 结果 |
| --- | --- |
| GET `/sync-state` | 在同一数据库读视图中返回 `repoId`、`headCommitId`、作品版本、水位、文件和附件引用。未收录返回 200、`exists=false` 及目标 `repoId`。调用方按返回的仓库 ID 上传对象。 |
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

有源码时，先向作品仓库上传对象，再提交脱敏元数据、源码、全部素材引用及快照。`snapshot.kind=replace` 携带完整文件清单，`expectedHead` 取本次查询的 `headCommitId`，空仓库取 `null`。复用快照用 `kind=reuse` 和固定的 `commitId`。同一源码版本再次发布时须包含此前登记的全部素材，包括仍然缺失的素材。漏传返回 400 `INVALID_ARGUMENT`。缩略图接受 PNG、JPEG、GIF 或 WebP，画布不超过 480×360；其他内容返回 400 `INVALID_ARGUMENT`。Catalog 在发布事务中调用 Storage 核对对象和提交快照。快照、主线更新、作品记录、历史和回执要么全部提交，要么一起回滚。回执包含作品 ID、观察 ID、源码版本、固定提交、文件完整性、缺件和源码水位。[完整请求样例与字段说明](https://github.com/goplus/rescratch/issues/52)

对象尚未上传、已确认缺失或需重新上传时返回 409 `OBJECT_REQUIRED`，仓库头变化返回 409 `REF_CONFLICT`。无效参数返回 400，令牌无效返回 401，仓库超出该令牌的授权范围返回 403。发生超时或 503 时，保留原编号与请求内容，查询回执或重放。

### 从本地导入作品

设置 `RESCRATCH_GIT_URL` 和 `RESCRATCH_IMPORT_TOKEN`，将上述发布请求保存在 `publication.json`。有源码或素材时，按各文件的 SHA-256 命名原件并放入同一目录。导入命令查重、上传所需对象、提交作品并输出回执。该操作可以在 Sync 停机时执行。

```sh
rescratch import 382035329 --publication publication.json --publication-id local-import-001 --objects ./objects
```

对象均已登记时可以省略 `--objects`。重试使用相同编号和同一份 JSON，直接导入的回执与历史没有采集轮次。
