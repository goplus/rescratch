# 第三方仓库接入与验收

一个接入身份代表一个网站。管理员在线开通身份后，网站可创建仓库、读取所有仓库已提交的文件和历史，只能向自己创建或导入的仓库推送。每次新增网站无需修改仓库名单或重启 Archive。同一网站的用户权限由网站自行管理。公开作品查询和下载仍可匿名使用。

## Windows 本地验收

在仓库根目录用 PowerShell 7.4 或更高版本执行。需要 Go 1.26 和 PostgreSQL 的 `initdb`、`pg_ctl`、`psql` 在 PATH 中。演示仅适用于可信的本机开发环境，使用回环地址、随机端口、临时 trust 数据库及本地对象目录，结束后清理。

```powershell
./scripts/demo-partners.ps1
```

[演示脚本](../../scripts/demo-partners.ps1)编译 CLI 和 Archive。网站 A 创建仓库并推送第一版，服务进程运行期间开通 B。B 拉取成功，向 A 推送返回 403。A 轮换凭据后，旧凭据返回 401，新凭据可以推送第二版。B 拉取第二版并按提交 ID 回读第一版。最后用独立测试库和本地作品样例验证并发导入与更新副本，成功时输出 `PASS`。

## 首次启用

1. 应用[数据库迁移](../采集与归档数据库迁移.md)至 022，并重新执行 `config/service-grants.sql`。历史仓库的 `owner_id` 为空，只有原有服务身份可按旧规则写入。管理员应先确认全部历史提交和素材适合所有接入网站读取。旧仓库不能通过重复建仓认领。
2. 为 Archive 进程独立设置 `RESCRATCH_PARTNER_ADMIN_TOKEN`，与采集、读取和内部导入凭据区分。未设置时不注册管理或第三方路由。首次发布需启动新版 Archive。多实例应先完成升级再开放第三方写入，回退前关闭第三方流量，避免旧实例绕过归属校验。
3. 仅向接入方转发 HTTPS 下的 `/internal/v1/partner/`。管理接口只在受控管理网络开放。保留原有内部路由供受信任的服务调用。CLI 仅允许本机回环地址使用 HTTP。

## 在线开通和轮换

下表中的路径相对于 `/internal/v1/admin/partners`。管理端使用独立的 Bearer 凭据。网站 ID 由管理员指定，长度 1 至 128，允许 ASCII 字母、数字、下划线和连字符。

| 方法和路径 | 行为 | 成功响应 |
| --- | --- | --- |
| `PUT /{id}` | 新增接入方 | 201，重名返回 409 |
| `POST /{id}/tokens` | JSON 提交未来的 `expiresAt`，采用 RFC3339 | 201，返回 `tokenId` 和仅此次可见的 `token` |
| `GET /{id}` | 查看状态 | 200，返回 `disabled` 和 `tokens`，每项含 `tokenId`、`expiresAt` 和可选的 `revokedAt` |
| `DELETE /{id}/tokens/{tokenId}` | 撤销一枚凭据 | 204 |
| `DELETE /{id}` | 停用身份及全部凭据，保留内容 | 204，当前没有重新启用接口 |

管理员示例假定已在受控环境配置 Archive 地址和管理员凭据。通过安全渠道将返回的凭据交给网站后端。数据库只保存摘要。换发时先签发新凭据，网站切换并验证成功后再按旧编号撤销。各实例在下一次请求时检查共享数据库，停用不回滚已完成的提交。

```powershell
$uri = "$env:RESCRATCH_GIT_URL/internal/v1/admin/partners/site-a"
$headers = @{Authorization = "Bearer $env:RESCRATCH_PARTNER_ADMIN_TOKEN"}
Invoke-RestMethod -Method Put -Uri $uri -Headers $headers -MaximumRedirection 0
$body = @{expiresAt = [DateTimeOffset]::UtcNow.AddDays(30).ToString('o')} | ConvertTo-Json
$issued = Invoke-RestMethod -Method Post -Uri "$uri/tokens" -Headers $headers -Body $body -ContentType application/json -MaximumRedirection 0
```

## 网站端 CLI

在网站后端配置 `RESCRATCH_GIT_URL` 和 `RESCRATCH_PARTNER_TOKEN`。仓库命令优先使用接入身份，认证失败不会改用静态服务凭据。以下命令从空目录开始，假定该网站尚未创建 `site-a-demo`。

```powershell
rescratch repo create site-a-demo
rescratch init --repo site-a-demo
Set-Content hello.txt 'version one'
rescratch push -m 'first version'
rescratch repo cat hello.txt
```

其他网站在空目录执行 `rescratch init --repo site-a-demo` 即可拉取，后续在同一目录执行 `rescratch pull`。`scratch-` 前缀保留给官方采集。第三方仓库 ID 规则与网站 ID 相同。

要从已归档且完整的作品开始独立创作，在另一个空目录执行以下命令。

```powershell
$copy = rescratch repo import 1449356570 --request-id demo-001 | ConvertFrom-Json
rescratch init --repo $copy.repoId
```

可加 `--version` 指定 64 位小写十六进制版本 ID。省略时使用该请求首次成功导入的当前版本。重试沿用同一请求编号和参数，另取编号将建立新仓库。导入复制提交中的文件和素材引用，后续推送只修改副本。内部 `rescratch import` 保持原有 Catalog 发布语义。

## 仓库 HTTP 契约

第三方请求携带网站 Bearer 凭据。以 `/internal/v1/partner/repos/{repoId}` 为前缀，以下操作的参数及回执沿用[仓库协议](archive.md)。

| 操作 | 方法及相对路径 | 权限 |
| --- | --- | --- |
| 建仓 | `PUT` 仓库根路径 | 当前网站成为所有者，同名 409 |
| 读取 | `GET /refs/heads/main`、`GET /commits/{commitId}/files`、`GET /commits/{commitId}/file?path=...` | 所有有效接入身份 |
| 写入 | `POST /objects/check`、`PUT /objects/{sha256}`、`PUT /operations/{operationId}` | 仅所有者。对象复用检查限于本仓库 |

`PUT /internal/v1/partner/imports/{requestId}` 接收 JSON，例如 `{"projectId":1449356570}`，可加 `versionId`。请求编号与网站 ID 使用相同字符和长度约束。首次返回 201，重放返回 200。两者返回相同的 `repoId`、`commitId`、`sourceVersion`。请求编号在网站内唯一。并发重试共用一份结果，建仓、对象引用、首个提交和回执在同一事务中提交。

无效参数返回 400，未认证或失效返回 401，越权写入返回 403，来源不存在返回 404。重名、主线冲突、请求编号对应不同参数或素材缺失返回 409。认证存储不可用返回 503。错误体包含 `code`、`message`、`requestId`，凭据原文不写入请求日志。
