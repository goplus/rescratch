# 第三方仓库接入与验收

一个接入身份代表一个网站。在开发者中心自助创建应用后，网站可创建仓库、读取自己的仓库及其他公开仓库的主线版本，只能向自己创建或导入的仓库推送。每次新增网站无需修改仓库名单或重启 Archive。同一网站的用户权限由网站自行管理。公开作品查询和下载仍可匿名使用。

## Windows 本地验收

在仓库根目录用 PowerShell 7.4 或更高版本执行。需要 Go 1.26 和 PostgreSQL 的 `initdb`、`pg_ctl`、`psql` 在 PATH 中。演示仅适用于可信的本机开发环境，使用回环地址、随机端口、临时 trust 数据库及本地对象目录，结束后清理。

```powershell
./scripts/demo-partners.ps1
```

[演示脚本](../../scripts/demo-partners.ps1)编译 CLI 和 Archive。网站 A 创建仓库并推送第一版，服务进程运行期间开通 B。B 拉取成功，向 A 推送返回 403。A 轮换凭据后，旧凭据返回 401，新凭据可以推送第二版。B 拉取第二版并按提交 ID 回读第一版。最后用独立测试库和本地作品样例验证并发导入与更新副本，成功时输出 `PASS`。

## 首次启用

1. 应用[数据库迁移](../采集与归档数据库迁移.md)至 025，并重新执行 `config/service-grants.sql`。历史仓库的 `owner_id` 为空，只有原有服务身份可按旧规则写入。管理员应先确认全部历史提交和素材适合管理员开通的受控网站读取。旧仓库不能通过重复建仓认领。
2. Archive 设置 `RESCRATCH_SELF_SERVICE=1` 后开放匿名创建和恢复管理，无需管理员凭据。默认关闭。关闭后自助 Token 也不能用于仓库接口。匿名浏览由 `RESCRATCH_PUBLIC_BROWSE=1` 单独开启，默认关闭。可另设独立的 `RESCRATCH_PARTNER_ADMIN_TOKEN` 启用内部管理接口。只设管理员凭据时保留原受控接入模式。首次发布需启动新版 Archive。多实例应先完成升级再开放第三方写入，回退前关闭第三方流量，避免旧实例绕过归属校验。
3. 将网站的 `/partners` 路由指向前端入口，在同一 HTTPS 域名下仅向 Archive 转发 `/internal/v1/partner/`。管理接口只在受控管理网络开放。保留原有内部路由供受信任的服务调用。CLI 仅允许本机回环地址使用 HTTP。

## 可选的内部管理接口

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

## 开发者中心

本地运行 `pnpm --dir web install --frozen-lockfile` 和 `./scripts/demo-partners.ps1 -Web`。打开脚本输出的 `/partners` 地址，新建应用并保存应用 ID、恢复密钥和 Access Token。用页面提供的服务地址和 Token 在另一个终端读取仓库 `demo`。回车关闭演示时会清理临时数据。日常 `pnpm --dir web dev` 默认向 `http://127.0.0.1:8092` 转发第三方接口，使用 `ARCHIVE_PROXY_TARGET` 可切换本地 Archive。

自助创建或导入的仓库默认公开。管理员开通的受控网站新建和导入的仓库、迁移前仓库默认不公开。自助网站可读取自己的仓库及其他公开仓库的主线版本。推送只允许所属应用。仓库名称仍全局唯一。应用名仅供展示，重名不授予已有应用权限。

应用 ID 和恢复密钥用于「管理已有应用」。恢复密钥和 Access Token 的原文仅在生成时提供，服务端仅保存摘要。请分开保管，网站后端只配置 Access Token。密钥丢失不能自助恢复管理权。换发时先验证新 Token，再按编号撤销旧 Token。请勿记录授权头或请求和响应正文。

以下路径相对于 `/internal/v1/partner/apps`。除创建外，管理操作使用恢复密钥作为 Bearer 凭据。仓库 API 使用 Access Token，两者不可互换。

| 方法与路径 | 参数及返回值 |
| --- | --- |
| `POST /`（使用无尾斜杠的 `/apps`） | JSON `{"name":"编程课堂"}`，名称 1 至 80 个字符。201 返回 `appId`、`recoveryKey`、`tokenId`、`token`、`expiresAt` |
| `GET /{appId}` | 200 返回 `name`、`repositories`、`tokens`、`usedBytes`、`repoLimit`、`byteLimit`，不含密钥原文 |
| `POST /{appId}/tokens` | 201 返回 `tokenId`、`token` 和 `expiresAt`，每枚访问凭据有效 30 天 |
| `DELETE /{appId}/tokens/{tokenId}` | 204 撤销指定凭据，其他凭据继续有效 |

格式错误返回 400，凭据无效或应用停用返回 401，凭据编号不存在返回 404，超额返回 429。全站每分钟最多创建 60 个匿名应用。每个匿名应用最多 100 个仓库、1 GiB 内容，单个上传对象最多 50 MiB。上传和导入按应用内 SHA-256 去重，包含历史版本。写入对象存储前预留额度，后端写入失败仍可能占用额度，重试相同内容不重复计费。配额不含提交元数据。自助应用最多保留 32 条 Token 记录，达到上限后优先替换已撤销或过期记录，若都有效则返回 429。

所有实例共用 `mirror.app_budget`，默认累计 1,000 个自助应用和 10 GiB 内容预算。不同应用分别计费，停用不返还额度。按部署容量调整 `max_apps` 和 `max_bytes`，不需重启。单个直接连接 IP 每分钟默认允许 5 次成功注册，独立于全站窗口；`registration_peer` 仅用于限速，在窗口结束后的下一次成功注册事务中清空。服务不读取客户端自报的转发头。反向代理部署时请在可信入口对 `POST /internal/v1/partner/apps` 按实际客户端 IP 限速（建议每分钟 5 次，超限返回 429），仅允许代理访问 Archive。确认入口生效后，可将 `peer_per_minute` 提高至 60，避免共享代理耗尽单来源额度。

进入管理中心后，在同一标签页点击侧栏「仓库」即可查看该应用名下的仓库，包括未公开的历史仓库。返回开发者中心无需再次填写。管理状态仅保存在页面内存，退出、关闭或刷新页面后清除。

管理视图的只读接口以 `/internal/v1/partner/apps/{appId}/repos` 为前缀，使用恢复密钥验证应用身份。列表、历史、文件清单和单文件的路径、参数与下方公开接口相同，只返回该应用的仓库和主线提交。其他应用的仓库返回 404。该入口随自助接入开启，不依赖匿名浏览开关。

## 公开仓库浏览

开启 `RESCRATCH_PUBLIC_BROWSE=1` 时，`/repositories` 和 `/repositories/{repoId}` 允许访客直接浏览应用仓库，无需在网页填写 Token。开发者中心的仓库名也可直接进入详情页。只有 `is_public=true` 的仓库及其主线提交公开。不会展示内部仓库、官方归档、未提交对象和 detached 快照。开放前应确认应用历史提交和提交说明均适合公开。写入和 CLI 仍需凭据。

只读 GET 接口位于 `/internal/v1/partner/public/repos`，前端路由由单页应用处理。开发时默认使用 `ARCHIVE_PROXY_TARGET`，独立只读实例可用 `ARCHIVE_BROWSE_TARGET` 指定。

| 请求示例（相对路径） | 200 响应 |
| --- | --- |
| `?q=demo&after=abc` | `items` 中包含 `repoId`、`head`、`message`、`fileCount`。可选名称搜索，不区分大小写。按仓库名每页最多 50 条，下一页将 `next` 传入 `after`，空字符串表示结束 |
| `/demo/history` | `head` 与 `items`，每项含 `commitId`、`parent`、`message`，从最新向前最多 50 条。用最后一项非空的 `parent` 作为下一页 `start` |
| `/demo/commits/{commitId}/files` | `files` 中包含 `path`、`size` 和 `sha256` |
| `/demo/commits/{commitId}/file?path=hello.txt` | 已提交的文件字节，按附件返回 |

参数不合法返回 400，找不到公开仓库、提交或文件返回 404。浏览器预览不超过 256 KiB 的 UTF-8 文本。点击「下载此版本」时按选定提交逐文件校验大小和 SHA-256，在浏览器中生成 ZIP。大型版本需要相应的本机内存。

## 网站端 CLI

在网站后端配置 `RESCRATCH_GIT_URL` 和 `RESCRATCH_PARTNER_TOKEN`。地址填写后端可访问的 Rescratch 服务根地址，包含协议及非默认端口，不含 `/partners`。开发者中心在本机预览时显示地址占位符，同源部署时显示当前站点地址。仓库命令优先使用接入身份，认证失败不会改用静态服务凭据。以下命令从空目录开始，假定该网站尚未创建 `site-a-demo`。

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
| 读取 | `GET /refs/heads/main`、`GET /commits/{commitId}/files`、`GET /commits/{commitId}/file?path=...` | 受控网站可读全部已提交内容；自助身份只读自己的仓库和公开主线，其余返回 404 |
| 写入 | `POST /objects/check`、`PUT /objects/{sha256}`、`PUT /operations/{operationId}` | 仅所有者。对象复用检查限于本仓库 |

`PUT /internal/v1/partner/imports/{requestId}` 接收 JSON，例如 `{"projectId":1449356570}`，可加 `versionId`。请求编号与网站 ID 使用相同字符和长度约束。首次返回 201，重放返回 200。两者返回相同的 `repoId`、`commitId`、`sourceVersion`。请求编号在网站内唯一。并发重试共用一份结果，建仓、对象引用、首个提交和回执在同一事务中提交。

无效参数返回 400，未认证或失效返回 401，越权写入返回 403，来源不存在返回 404。重名、主线冲突、请求编号对应不同参数或素材缺失返回 409。认证存储不可用返回 503。错误体包含 `code`、`message`、`requestId`，凭据原文不写入请求日志。
