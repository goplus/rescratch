# 文件下载与内容预览 API

供 CLI 读取原始源码，以及页面下载素材、查看缩略图。实现依据：[文件 handler 与读取契约](../../../internal/web/http/files.go)、[业务对象定位](../../../internal/web/query/works.go)。版本引用校验见[版本历史](versions.md)，通用错误见[API 入口](../README.md)。

Web 通过 Archive 私有接口取得源码和素材的短期签名地址，经 HTTPS 读取 Kodo。服务令牌只发给 Archive。素材须由指定源码引用。按需素材在响应前校验文件名 MD5，限 16 MiB。当前封面在开启 mirror_images 后按可见作品 ID 读取，历史封面沿用历史附件。

用户头像由业务 API 单独提供，使用 inline 和条件缓存，见[用户资料与头像](discussion.md#用户资料与头像)。独立内容域不提供头像。

## 原始项目文件

```text
GET /api/v1/projects/{projectId}/versions/{versionId}/raw
```

projectId 为正 int64；versionId 是完整小写 SHA-256 或至少 8 位唯一前缀。可用查询参数 `historyId` 固定事件，不要求请求正文。成功 `200` 返回归档时的原始字节，不重新序列化 JSON。外部素材缺失不影响读取原件。

| 格式 | Content-Type | 下载文件名后缀 |
| --- | --- | --- |
| scratch3_json / scratch2_json | application/json | project.json |
| sb2_zip | application/zip | project.sb2 |
| scratch1_binary | application/octet-stream | project.sb |
| unknown | application/octet-stream | project.bin |

文件名带 projectId 和源码 hash 前 12 位。成功响应设置 `Content-Disposition: attachment`、`Content-Length`、`X-Content-Type-Options: nosniff`。Storage 若压缩对象，必须恢复原始字节，长度使用恢复后的大小。

`ETag` 是带双引号的完整源码 hash。If-None-Match 按 GET 的弱比较匹配，支持多个完整标签和 `W/"hash"`；引号内的逗号属于标签内容，只有整个字段值为 `*` 时才作为通配符。匹配时返回 `304`，携带 ETag、无正文，不读取对象正文；仍先校验项目、版本、可信对象记录及文件读取器是否已装配。没有读取器时，普通 GET 和条件 GET 均返回 `503 SERVICE_UNAVAILABLE`，不返回 ETag 或 304。

成功文件及该 304 使用 `Cache-Control: private, no-cache`：浏览器可保存私有副本，复用前必须重新校验；CLI 也可保存 ETag 发条件请求。JSON 和错误响应保持 no-store，错误不会沿用成功文件的 ETag。

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100/versions/bbbbbbbb/raw' --output project.json
```

## 版本素材

```text
GET /api/v1/projects/{projectId}/versions/{versionId}/assets/{md5ext}
```

可用查询参数 `historyId` 固定事件。URL 解码一次后，md5ext 必须完整匹配：

```text
^[a-f0-9]{32}[.][a-z0-9]{1,16}$
```

先唯一解析版本并检查该素材引用，随后读取该读视图已固定的对象。未引用或素材状态为 missing / bad_hash / lost，返回 `404 ASSET_NOT_FOUND`，不会尝试从 Scratch 或任意 Kodo key 获取文件。

成功 `200`，原始字节不变。按扩展名白名单设置 PNG、JPEG、GIF、WebP、SVG、WAV、MP3 的 MIME；未知扩展名使用 application/octet-stream。业务 API 始终 attachment，文件名为已校验的 md5ext。SVG 额外设置：

```text
Content-Security-Policy: sandbox; default-src 'none'
```

下载路径由[版本详情](versions.md#projectversiondetailresponse)返回，其中使用完整源码 hash。不接受调用方指定对象地址、访问令牌或文件系统路径。

## 当前或历史缩略图

```text
GET /api/v1/projects/{projectId}/thumbnail
```

| 查询参数 | 类型 | 说明 |
| --- | --- | --- |
| historyId | 正 int64，可选 | 省略时读取当前属性；指定时读取该事件时间点有效的归档缩略图 |

显式空值、非正数、溢出、未知或重复参数返回 400。没有对应历史事件返回 `404 HISTORY_NOT_FOUND`，没有归档缩略图返回 `404 THUMBNAIL_NOT_FOUND`。历史路径中的 historyId 由[历史详情](versions.md#projecthistorydetailresponse)返回，不跟随当前缩略图变化。

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100/thumbnail?historyId=300' --output thumbnail.bin
```

按文件签名识别 PNG、JPEG、GIF、WebP；其他格式（包括 SVG、HTML）使用 application/octet-stream。归档接受的 SVG 和未知图片容器保留原始字节，仅供附件下载。业务 API 的缩略图端点始终 attachment，并设置 nosniff。

## 独立内容域

在 Web 配置中设置 `server.content_listen: 127.0.0.1:8082` 并重启，独立监听器仅提供素材和缩略图预览。将公开内容源转发到该监听器，移除 Cookie 和 Authorization 请求头，并为业务页面来源设置 `Access-Control-Allow-Origin`。构建前端时将 `VITE_CONTENT_ORIGIN` 设为浏览器能访问的内容源，与业务页面使用不同源。留空 `server.content_listen` 可关闭预览监听。

代理与 Web 分属不同容器时，可在两者共用的私有网络内监听 `0.0.0.0:8082`。仅对外发布代理端口，预览端口只允许代理访问。

内容 handler 保留相同的版本/素材引用校验。只有签名匹配扩展名白名单时使用 inline，否则作为 application/octet-stream 下载。缩略图只允许上述四类栅格图片 inline；SVG 缩略图不进入素材 SVG 的预览校验，始终作为附件下载。

MP3 预览同时识别 ID3 标签和文件开头的 MPEG Layer III 帧头，支持 MPEG-1、MPEG-2、MPEG-2.5。帧头校验同步位、版本、音频层、比特率、采样率和保留字段；截断或非法帧头不内联，正文中偶然出现的同步字节也不作为识别依据。此处做格式识别，不执行完整音频解码。

SVG 预览仅检查不超过 2 MiB 的文件：必须是 SVG 命名空间的 svg 根元素、完整有效 XML，禁止 DTD、外部实体和额外根元素，并带 sandbox CSP。无效或超过预览上限的 SVG 作为二进制下载；业务 API 的原始 SVG 下载不受该预览上限限制。前端只能通过 `<img>` 展示 SVG，不注入 HTML。

SVG 校验额外拒绝同一元素上的重复属性（按命名空间与属性名判断）。XML 声明只能在文档开头，可在其前保留 UTF-8 BOM；根元素内部、根元素之后、重复声明或声明前有空白/注释均不可预览。不合格的文件仍返回原始字节，以 application/octet-stream 和 attachment 下载。

## 错误与流式读取

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | INVALID_ARGUMENT | ID、hash、md5ext 或查询参数无效 |
| 404 | PROJECT_NOT_FOUND / VERSION_NOT_FOUND | 项目或版本不存在 |
| 502 | ASSET_HASH_MISMATCH | 按需素材摘要不符，包括返回 200 的错误占位图 |
| 404 | ASSET_NOT_FOUND | 所选版本不引用该素材或该素材已登记不可用 |
| 404 | HISTORY_NOT_FOUND / THUMBNAIL_NOT_FOUND | 没有历史事件或没有归档缩略图 |
| 409 | AMBIGUOUS_VERSION_PREFIX | 源码前缀不唯一 |
| 409 | HISTORY_SNAPSHOT_UNAVAILABLE | 素材请求指定了无法确定素材状态的旧观察 |
| 405 | METHOD_NOT_ALLOWED | GET 以外的方法，含 HEAD |
| 500 | `INTERNAL_ERROR` | 文件查询或打开对象时发生未归类错误，响应不含原始错误信息 |
| 503 | SERVICE_UNAVAILABLE | 读取器未装配、已确认的存储依赖故障、对象未校验或首次读取校验失败 |

已登记可读对象在 Storage 中丢失时返回 503，可附 `details.reason=ARCHIVED_OBJECT_LOST`。HTTP 开始输出后发生读取失败或截断，会中断下载，不追加 JSON 错误；客户端应按 Content-Length 判断是否完整，不把部分数据作为成功文件发布。

Storage Read 同时返回数据和校验错误时，该段数据不发送给客户端。达到登记长度后仍会确认 EOF，只有长度匹配且读取校验成功才发送最后一段；多余字节、短读、最后一次 Read 的校验错误或紧随足量数据后的错误都属于失败。错误在响应前发现时返回 503，已输出时中断并保持响应长度不完整；客户端须检查读取错误及 Content-Length。空文件同样验证 EOF，不因长度为 0 跳过校验。确认摘要不符时，服务记录该次读取所对应的验证状态为 `bad_hash`。已完成的补传保留其新验证状态。

一次请求先固定对象引用再读取，下载期间不重新解析当前版本或素材映射。响应不暴露 blobId、Kodo key、凭据或预签名 URL。ZIP 及弱 ETag 见[单版本导出](export.md)，管理查询见[采集运行](collection-runs.md)。

文件定位查询最多 10 秒，查完即释放短上下文；raw 只查询源码引用，素材只查询指定 `(projectId, versionId, md5ext)` 的引用与对象，不聚合整个版本清单，也不查询 sourceModifiedAt。完整素材清单仅由版本详情接口加载。

文件正文沿用原请求的取消信号，独立使用 30 秒无读写进度的空闲超时。文件 handler 通过 ResponseController 解除普通响应的总 WriteTimeout，并为每次实际写入和 flush 设置 30 秒期限；持续有进度的下载可以超过 10 秒或 30 秒。首次读取或打开对象超时在发送正文前返回 503；输出后超时或截断会中断下载。客户端断开会取消 Storage 操作并关闭读取流，不以取消元数据查询的方式中断正常传输。

素材和缩略图成功响应同样使用 private, no-cache。它们当前未提供 ETag/304，浏览器复用前需重新获取；raw 支持上述 ETag 重验证。没有采用 immutable 长缓存，以便重验证时检查版本引用和对象可用状态。
