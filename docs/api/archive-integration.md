# 用 archive 发布一个 Scratch 作品

网站可在侧边栏的「开发者中心」[领取 Token 并配置后端](partners.md#开发者中心)。进入管理中心后，点击侧栏「仓库」可核对自己应用的提交和下载指定版本，包括未公开的历史仓库。[匿名浏览](partners.md#公开仓库浏览)只展示公开仓库。接入网站自主建仓、拉取其他公开仓库或复制已归档作品时，使用[第三方仓库接口和可执行演示](partners.md)。下文适用于受信任的 Catalog 发布方，可以推进官方作品的归档历史。

XBuilder 等调用方可以直接保存源码并取得回执。以下示例需要 Bash、curl 7.82 或以上版本、Python 3 和 sha256sum。在专用测试库选一个尚未收录的作品编号，在同一终端、同一临时目录执行。跨机器接入时把 `ARCHIVE_URL` 设为部署方提供的私有 HTTPS 地址。

## 配置令牌

archive 进程从 YAML 指定的环境变量读取令牌。发布方持有 `RESCRATCH_STORAGE_TOKEN`，读方持有 `RESCRATCH_READ_TOKEN`。两者都配置时必须不同。只配置发布令牌时，它也可以读取。独立读令牌可以查询状态、下载对象和读取发布方 `sync` 的回执，不能上传、协商复用或发布作品。导入身份的回执用原导入令牌查询。

```yaml
archive:
  listen: 127.0.0.1:8092
  publisher_token_env: RESCRATCH_STORAGE_TOKEN
  reader_token_env: RESCRATCH_READ_TOKEN
  importer_token_env: RESCRATCH_IMPORT_TOKEN
  repositories: []
```

启动命令为 `go run ./cmd/rescratch-archive -config config/archive.local.yaml`。数据库账号、迁移和存储目录见[归档部署说明](archive.md#本地存储)。在调用方环境设置部署方发放的令牌，再准备请求地址。

```bash
set -euo pipefail
base=${ARCHIVE_URL:-http://127.0.0.1:8092}
id=${PROJECT_ID:-84001}
project="$base/internal/v1/catalog/projects/$id"
reader() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_READ_TOKEN:-${RESCRATCH_STORAGE_TOKEN:?}}"; }
publisher() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_STORAGE_TOKEN:?}"; }
```

## 查询作品状态并建仓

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
