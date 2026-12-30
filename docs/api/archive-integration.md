# 用 archive 发布一个 Scratch 作品

XBuilder 等调用方可以直接保存源码并取得回执。以下示例需要 Bash、curl 7.82 或以上版本、Python 3 和 sha256sum。在专用测试库选一个尚未收录的作品编号，在同一终端、同一临时目录执行。将 `ARCHIVE_URL` 设为部署方提供的私有 HTTP/HTTPS 地址；同机默认回环 HTTP，跨机推荐 HTTPS。明文 HTTP 须运行在部署方保护的内部链路上，Bearer 令牌本身不加密传输；链路要求见[归档部署说明](archive.md#本地存储)。

## 配置令牌

archive 进程从 YAML 指定的环境变量读取令牌。发布方持有 `RESCRATCH_STORAGE_TOKEN`，读方持有 `RESCRATCH_READ_TOKEN`。两者都配置时必须不同。只配置发布令牌时，它也可以读取。独立读令牌可以查询状态、下载对象和读取发布方 `sync` 的回执，不能上传、协商复用或发布作品。导入身份的回执用原导入令牌查询。

```yaml
server:
  listen: 127.0.0.1:8092
auth:
  publisher_token_env: RESCRATCH_STORAGE_TOKEN
  reader_token_env: RESCRATCH_READ_TOKEN
  importer_token_env: RESCRATCH_IMPORT_TOKEN
repositories: []
```

启动命令为 `go run ./cmd/rescratch-archive -config config/rescratch-archive.local.yaml`。数据库账号、迁移和存储目录见[归档部署说明](archive.md#本地存储)。在调用方环境设置部署方发放的令牌，再准备请求地址。

```bash
set -euo pipefail
base=${ARCHIVE_URL:-http://127.0.0.1:8092}
case "$base" in
  http://*|https://*) ;;
  *) printf '%s\n' 'ARCHIVE_URL must use HTTP or HTTPS' >&2; exit 1 ;;
esac
id=${PROJECT_ID:-84001}
project="$base/internal/v1/catalog/projects/$id"
reader() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_READ_TOKEN:-${RESCRATCH_STORAGE_TOKEN:?}}"; }
publisher() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_STORAGE_TOKEN:?}"; }
```

## 查询作品状态并建仓

复访只需要仓库 ID 时，调用 `repoID, err := client.RepoID(ctx, projectID)` 或 `reader "$project/sync-state?view=repo"`。服务返回 `{"projectId":84001,"repoId":"scratch-84001"}`，请直接使用返回的 `repoId`。旧服务忽略该参数，客户端仍能从完整响应读取这两个字段。需要提交快照时，继续按下例获取完整状态和 HEAD。

`sync-state` 即使在作品首次发布前也返回 200。保留 `repoId` 和 `headCommitId`，首次发布时后者为 `null`。对象上传前用返回的仓库名建仓，首次返回 201，仓库已存在返回 200。

```bash
reader "$project/sync-state" > state.json
repo=$(python3 -c 'import json; print(json.load(open("state.json"))["repoId"])')
objects="$base/internal/v1/repos/$repo"
publisher -X PUT "$objects"
```

## 检查并上传源码

摘要和长度都按文件的原始字节计算。检查返回 200，`available` 表示对象可以复用。只上传 `missing` 里的对象。首次上传返回 201，已登记的相同对象返回 204。

```bash
printf '%s' '{"targets":[]}' > project.json
sha=$(sha256sum project.json | cut -d' ' -f1)
publisher --json "{\"objects\":[{\"algorithm\":\"sha256\",\"digest\":\"$sha\"}]}" "$objects/objects/check" > check.json
if python3 -c 'import json,sys; sys.exit(0 if json.load(open("check.json"))["missing"] else 1)'; then
  publisher -X PUT -H 'Content-Type: application/octet-stream' --data-binary @project.json "$objects/objects/$sha"
fi
```

## 发布并读回执

为这次观察保存固定的 `publicationId` 和请求文件。文件清单包含刚上传的源码，`expectedHead` 使用第一步读到的值。首次发布返回 201，回执包含 `versionId`、`commitId` 和 `publicationId`。读回执返回 200。

```bash
python3 - "$id" "$sha" <<'PY'
import json, os, sys
state = json.load(open("state.json"))
file = {"path": "project.json", "sha256": sys.argv[2], "size": os.path.getsize("project.json")}
publication = {
    "observedAt": "2026-01-01T00:00:00Z", "result": "ok", "collectionStatus": "complete",
    "repoId": state["repoId"], "metadata": {"id": int(sys.argv[1]), "public": True},
    "source": {**file, "format": "scratch3_json"},
    "snapshot": {"kind": "replace", "expectedHead": state["headCommitId"], "files": [file]},
}
with open("publication.json", "w") as output:
    json.dump(publication, output)
PY
key="$project/publications/guide-1"
publisher -X PUT --json @publication.json "$key" > created.json
reader "$key" > receipt.json
cmp created.json receipt.json
python3 -c 'import json; r=json.load(open("receipt.json")); print(r["publicationId"], r["commitId"], r["versionId"])'
```

## 重试和错误处理

- 同一发布身份用相同的 `publicationId` 重放同一请求，返回 200 和原回执。响应丢失时直接查询回执或重放保存的 `publication.json`。
- 使用同一键修改观察时间、快照或内容，会返回 409 `PUBLICATION_MISMATCH`。新的观察使用新的发布编号。
- 普通仓库的 `PUT /internal/v1/repos/{repo}/operations/{operationId}` 接受快照操作编号。相同操作重放返回同一 `commitId`，同键不同请求返回 409 `OPERATION_MISMATCH`。这条路由要求仓库在显式名单中。作品发布会在同一事务中提交快照并写入回执。

| HTTP | 错误码 | 调用方处理 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT`、`OBJECT_HASH_MISMATCH` | 核对请求字段、字节和摘要 |
| 401 / 403 | `UNAUTHENTICATED` / `PERMISSION_DENIED` | 核对令牌、身份和仓库授权 |
| 404 | `REPO_NOT_FOUND`、`OBJECT_NOT_FOUND`、`COMMIT_NOT_FOUND`、`FILE_NOT_FOUND`、`PUBLICATION_NOT_FOUND` | 核对标识符及回执所属发布方 |
| 409 | `OBJECT_REQUIRED`、`REF_CONFLICT` | 补传缺件，或根据 `details.currentHead` 重新规划发布 |
| 409 | `PUBLICATION_MISMATCH`、`OPERATION_MISMATCH` | 核对原请求和重放键 |
| 500 / 503 | `INTERNAL_ERROR` / `STORAGE_UNAVAILABLE` | 保存 `requestId`，查回执后按原键重试 |

[完整接口契约](archive.md#错误响应) · [可直接运行的独立客户端](../../examples/archive/publish.sh) · [使用 PostgreSQL 的 HTTP 示例测试](../../internal/archive/http/example_test.go)

## 补充作者身份和讨论

以下请求只用于 Sync 已确认发布的公开作品。假设作品 100 的作者为 22，先 `PUT /internal/v1/catalog/projects/100/author`，再 `POST /internal/v1/catalog/projects/100/comments` 提交一级评论。

```json
{"userId":22,"username":"creator"}
```

```json
{"items":[{"commentId":501,"userId":21,"username":"reader","content":"第三关怎么过？","createdAt":"2026-01-02T01:00:00Z"}]}
```

每页在同一事务内批量写入用户和一级评论。重复提交不覆盖已有评论，任一写入失败时整页回滚。评论只关联用户身份，不触发头像下载。Web 仅展示已归档且校验有效的头像，否则显示占位符。

配置测试库后执行 `go test -run TestExampleAuthorAndCommentPages ./internal/archive/http`，可验证[写入、重放和头像读取](../../internal/archive/http/community_test.go)。

## 仅检查元数据、分页评论和修复素材

执行下列示例前，归档库需应用 `041_archive_metadata.sql` 并按 [服务授权](../../config/service-grants.sql) 给归档账号授予分页回执表的查询和插入权限。沿用前文的测试作品与函数。仅检查元数据时同时传 `result=metadata` 和 `collectionStatus=metadata`，不带源码、素材、快照和封面。观察编号与本次修改时间供后续归档核对。重复请求使用原操作号和原请求体。

```bash
publisher -X PUT --json "{\"observedAt\":\"2026-01-02T00:00:00Z\",\"repoId\":\"$repo\",\"result\":\"metadata\",\"collectionStatus\":\"metadata\",\"metadata\":{\"id\":$id,\"public\":true,\"history\":{\"modified\":\"2026-01-01T01:00:00Z\"}},\"metrics\":{\"views\":31}}" "$project/publications/metadata-2"
reader "$project/publications/metadata-2"
reader --head "$objects/objects/$sha"
publisher --json '{"operationId":"92b9401b-26c5-46a8-bb2e-1c2c77ab8f16","items":[]}' "$project/comments"
```

修复时先读指定版本已登记的素材，再上传或复用完整性校验通过的对象，向同一路径 PUT 对象的 `sha256` 和 `size`。历史版本修复不会回滚作品的当前版本。可执行示例 [TestExampleRepairHistoricalAsset](../../internal/archive/http/repair_test.go) 覆盖缺件、权限、重投、版本变更和只读核对。设置一次性测试集群的 `TEST_DATABASE_URL` 后执行 `go test -count=1 -run Example ./internal/archive/http/`。

## 素材与源码直传

默认关闭。先应用 `051_direct_uploads.sql` 并按 `config/service-grants.sql` 为 Archive 账号授予新表权限，再升级 Archive，再在单台 Executor 启用。Archive 的 `storage.kodo.hash_domain` 必须是对应私有桶的 HTTPS 域名，例如 `https://assets.example.com`，不带路径。确认域名按完整查询参数区分缓存，支持签名访问和 [qhash](https://developer.qiniu.com/products/dora/file-processing/2-file-hash-value-qhash)。先在隔离桶验证 SHA-256、MD5、禁止覆盖和清理权限。qhash 按输入量计费。

Archive 的 `storage.kodo.verify_workers` 控制直传确认并发，0 使用默认值 32。Executor 的 `collection.direct_upload_min_bytes` 为直传阈值，单位为字节，范围 0 到 67108864。0 关闭。非零时，源码和素材共享 `asset_upload_workers` 和 `asset_buffer_bytes`。小对象、缩略图、元数据、local 后端和已知损坏对象仍走原 PUT。切回原路径时先把各 Executor 阈值改为 0 并排空在途确认。保留 Archive 域名配置，直到未采用的对象清理完成。

Executor 在同一进程内分别合并申请和确认，满 64 项或首项等待 2 ms 就发送。跨仓批次逐项传 `repo`，所有仓库鉴权通过后才开始处理。单仓也可使用 `/internal/v1/repos/{repoId}/objects/prepare` 和 `/internal/v1/repos/{repoId}/objects/complete`，此时可省略 `repo`。两个 POST 都使用发布方凭证和 JSON 数组，每批 1 到 64 项，按输入顺序返回。HTTP 200 仍需逐项判断状态。请求格式错误返回 400，凭证错误或无权访问返回 401 或 403。

1. 向 `/internal/v1/repos/uploads/prepare` 发送对象描述。每项包含成员名、类型、大小、SHA-256，素材另带 MD5。下例为内容 `hello` 的摘要。

```json
[{"repo":"scratch-41","member":"5d41402abc4b2a76b9719d911017c592.svg","kind":"asset","size":5,"sha256":"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824","md5":"5d41402abc4b2a76b9719d911017c592"}]
```

2. `ready` 表示可复用，`proxy` 表示使用原 PUT。收到以下 `upload` 响应时，用独立 HTTPS 客户端向 endpoint 表单上传 token、key、file。不要转发 Archive 令牌，不跟随重定向，不记录凭证。示例凭证已省略。

```json
[{"state":"upload","id":"c283282c-e396-4454-85d9-f44c15df6846","endpoint":"https://upload.example.com","key":"prefix/direct/c283282c-e396-4454-85d9-f44c15df6846","token":"REDACTED"}]
```

3. 向 `/internal/v1/repos/uploads/complete` 提交 `[{"repo":"scratch-41","id":"c283282c-e396-4454-85d9-f44c15df6846"}]`。只有收到匹配编号的 `ready` 才能引用该对象。作品发布仍需按原流程完成。

两步都可能返回 `retry` 或 `rejected`。前者退避后重试，后者检查提交内容和权限，不得绕过校验。确认超时先用原编号重试。节点重启后可重新申请，同一调用身份、仓库、类型、大小和摘要组合能找回待确认上传，即使成员名变化。凭证有效期 15 分钟，仅可新增指定对象，禁止覆盖。

Archive 合并并发的 Stat 请求，核对大小并复用返回的素材 MD5。只有素材缺少该字段时才调用 `qhash/md5`。所有新直传文件都必须通过 `qhash/sha256` 校验。随后在同一事务中登记存储键、仓库引用和完成状态，无需复制文件。

**不要给 `<prefix>/direct/` 设置自动删除规则。** 已采用的键长期保存。凭证过期后清理已完成和已拒绝的记录，未完成记录另留一天恢复。清理程序只删除未被物理对象表采用的文件，包括并发上传的多余副本。

归档耗时日志中的 `direct_prepare`、`direct_upload`、`direct_confirm` 分别记录申请、正文传输、确认耗时。确认重复时应只增加确认次数。直传请求体和原接口请求体共用执行器上传计量。

隔离数据库示例可运行 `go test ./internal/archive/http -run TestExampleDirectUpload -v`。需先设置 `TEST_DATABASE_URL`，示例使用真实 PostgreSQL 和模拟存储端，不产生七牛费用。
