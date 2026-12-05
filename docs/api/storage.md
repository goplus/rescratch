# Storage 私有 API

## 本地存储

本地和 Kodo 后端都要求 PostgreSQL 模式，不传 `-fixture`，并要求 `-listen` 使用回环地址。默认值为 `127.0.0.1:8080`。应用[数据库迁移](../开发说明.md#安装与升级-m1-业务表)后再启动。归档服务使用 `rescratch_git` 数据库账号。建账号和授权见[采集与归档数据库迁移](../采集与归档数据库迁移.md)和[授权脚本](../../config/service-grants.sql)。

回环入口使用 HTTP，并与 Web API 共用监听器。公网反向代理须排除 `/internal/`。跨机器的服务间调用须经仅向调用方开放的私有 HTTPS 入口转发。

用 `-storage-dir` 指定与数据库配套的本地对象目录，用 `-storage-repos` 列出允许服务令牌读写的仓库 ID。仓库 ID 用逗号分隔，两侧空格会被忽略。令牌从 `RESCRATCH_STORAGE_TOKEN` 环境变量读取。

```powershell
go run ./cmd/rescratch-server -config config/rescratch.local.yaml -storage-dir "<本地对象目录>" -storage-repos "demo,import-demo"
```

采集端需要处理名单外的新作品时，给 Git Server 加上 `-allow-new-projects`。如果只运行作品归档，可以省略 `-storage-repos`。Sync 继续使用 `RESCRATCH_STORAGE_TOKEN`，Git Server 按以下范围授权。

| 使用服务令牌访问的仓库 | 允许的操作 |
| --- | --- |
| `-storage-repos` 中明确列出的仓库 | 沿用原权限，包括通用快照提交 |
| 开启 `-allow-new-projects` 后，名单外形如 `scratch-12345` 的作品仓库 | 查询作品状态、建仓、检查和读写对象，通过 Catalog 发布和查询回执 |

作品编号采用正的 64 位整数的标准十进制写法，例如 `scratch-01` 不属于这个范围。仅通过新规则获准的作品仓库，直接提交通用快照会返回 `403 PERMISSION_DENIED`。共用同一令牌的命令行具有相同权限。可选导入令牌仍按显式名单授权。对象查重只从当前令牌可读取的仓库复用已验证的文件。

## Kodo 存储

应用相同的 PostgreSQL 迁移，使用和目标 Bucket 及前缀配套的数据库。已有本地对象需要迁移字节后才能切换后端。环境变量 `QINIU_ACCESS_KEY` 和 `QINIU_SECRET_KEY` 提供 Kodo 凭据，`RESCRATCH_STORAGE_TOKEN` 提供私有 API 令牌。

```powershell
go run ./cmd/rescratch-server -config config/rescratch.local.yaml -storage-kodo-bucket xscratch -storage-kodo-region na0 -storage-kodo-prefix "<经确认的对象前缀>" -storage-repos demo
```

对象前缀由字母、数字、连字符、下划线和分隔符 `/` 组成。上传凭证限定到单个对象键，并允许按原摘要修复。协商读取 Kodo 对象元信息，下载通过 SDK 签名的源站地址。归档前缀应保留历史对象，参见 M1 规格的保留规则。

已有仓库引用且已验证的旧素材可直接按原 MD5 查询和发布。新对象用 SHA-256 建索引；对象缺失时，可向对应的 SHA-256 地址补传原字节。

## 路由

请求携带 `Authorization: Bearer <service-token>`。通用仓库提交使用 `RESCRATCH_STORAGE_TOKEN`；导入令牌调用 `PUT .../operations/{operationId}` 返回 `403 PERMISSION_DENIED`。导入方通过[归档成果交接](catalog.md)发布作品。当同一令牌有权读写两个仓库时，目标仓库可通过对象协商复用源仓库的已验证对象。

| 方法和路径 | 行为 |
| --- | --- |
| `PUT /internal/v1/repos/{repoId}` | 首次创建返回 `201`，已存在返回 `200`，响应含 `repoId` |
| `POST .../objects/check` | 提交最多 256 项的 `objects` 数组，按 `sha256` 或 `md5` 查询，返回 `available` 和 `missing`。更多对象需拆批，超限返回 `400 INVALID_ARGUMENT` |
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

安装 `go install ./cmd/rescratch`，设置 `RESCRATCH_GIT_URL` 为 Git Server 的私有 HTTPS 地址，并在环境中设置 `RESCRATCH_STORAGE_TOKEN`。以下示例假定 `demo` 已加入服务的仓库白名单。在空工作目录执行：

```sh
rescratch repo create demo
rescratch init --repo demo
echo hello > hello.txt
rescratch status
rescratch push -m "first revision"
rescratch ls
rescratch repo cat hello.txt
```

`push` 输出提交编号。换一个空目录，执行 `rescratch init --repo demo` 和 `rescratch pull` 即可取回文件。用 `rescratch repo cat hello.txt --commit <提交编号>` 读取当时的内容。这些命令只访问 Storage 的仓库接口。

| HTTP | 稳定错误码 |
| --- | --- |
| 400 | `INVALID_ARGUMENT`、`OBJECT_HASH_MISMATCH` |
| 401 / 403 | `UNAUTHENTICATED` / `PERMISSION_DENIED` |
| 404 | `REPO_NOT_FOUND`、`OBJECT_NOT_FOUND`、`COMMIT_NOT_FOUND`、`FILE_NOT_FOUND` |
| 409 | `OBJECT_REQUIRED`、`REF_CONFLICT`、`OPERATION_MISMATCH` |
| 503 | `STORAGE_UNAVAILABLE` |

错误正文含 `code`、`message`、`requestId`。引用竞争时另有 `details.currentHead`。本地对象丢失时可通过同一摘要重新上传来修复。[完整契约](../M1%20Sync%20与%20Storage%20Spec.md#3-sync--storage)
