# Scratch 作品归档

作品归档只使用 Kodo。Executor 读取 Scratch 元数据和原始作品文件，直接上传源码。双空间模式下，Web 在用户预览、下载或导出时读取素材，Kodo 在未命中时回源。Executor 不下载素材，也不接收 Kodo AK/SK。

## 服务准备

- 在隔离数据库应用迁移至 `060_archive_views_remixes.sql`，再按 `config/service-grants.sql` 授权。每个作品在 `archive.projects` 有一行当前状态，`archive.project_versions` 按作品和源码摘要去重。已有库先按[迁移说明](../采集与归档数据库迁移.md)预演并回填，再切换服务。旧表留存，常规归档不写仓库、提交、文件关系和属性或指标历史。
- 在 `config/rescratch-archive.example.yaml` 中替换示例空间、区域、前缀和私有域名。域名须支持 HTTPS、私有下载和 qhash，服务账号须具有抓取、查验、列举、移动、删除临时对象和签发上传凭证的权限。
- 分开配置 `RESCRATCH_STORAGE_TOKEN` 和 `RESCRATCH_READ_TOKEN`。使用受保护的内部网络。不得记录上传凭证、带签名的地址或 Scratch 项目令牌。
- 该路径不读取原有仓库文件。切换前须离线迁移现存对象与当前指针，逐版本验证下载并安排回滚。不能直接在存量环境切换。

旧版 CLI 的 `repo`、`init`、`pull`、`push` 和 `import` 仍可连接旧协议服务。当前 Archive 不提供通用仓库写入、提交、快照或导入令牌入口。旧附件可通过只读对象接口访问。升级 Executor 前按[开发说明](../开发说明.md)移除旧上传配置。

## 配置双空间

在 Archive 的 `storage.kodo` 中保留区域和密钥环境变量配置，按下例设置两个空间。域名须绑定到对应空间并支持私有 HTTPS 访问，不带路径、查询参数和片段。

```yaml
storage:
  driver: kodo
  kodo:
    bucket: rescratch
    prefix: rescratch
    origin_domain: https://rescratch.kodo-us-north-1.qiniucs.com
    image_domain: https://rescratch.gopluscdn.com
    asset_bucket: rescratch-asset
    asset_domain: https://rescratch-asset.gopluscdn.com
```

| 空间 | 对象键 | 写入方式 |
| --- | --- | --- |
| rescratch | `rescratch/projects/{project_id}/` 下的源码和元数据 | 主动上传，禁用该前缀的回源 |
| rescratch | `get_image/user/{user_id}_90x90.png`、`get_image/project/{project_id}_480x360.png` | 仅 `get_image/` 前缀回源到 `https://uploads.scratch.mit.edu` |
| rescratch-asset | 根目录 `{md5ext}` | 整桶回源到 `https://assets.scratch.mit.edu` |

升级时将旧 `hash_domain` 替换为 `origin_domain`，填写主空间原生域名。源码和旧素材下载、qhash 校验直连该域名，避免 CDN 将校验结果与文件混缓存。图片和按需素材分别使用独立的 CDN 域名。校验签名有效期 1 分钟，下载签名有效期 5 分钟。

主空间名和对象前缀都为 `rescratch`。源码 URL 的路径以 `/rescratch/projects/` 开头，图片路径以 `/get_image/` 开头。素材使用独立域名，路径为 `/{md5ext}`。切换主空间前先核对存量对象，变更配置不会搬迁旧空间的数据。

1. 在 Kodo 为两个空间配置 404 普通回源，保留原路径，Host 留空，关闭 URL 参数保留。禁止转发授权头。限制公开访问并配置流量告警。
2. 先执行迁移，再更新 Discovery、Executor、Web 和 Archive。确认旧任务已对账后同时配置 `image_domain` 和两个 `asset_*` 字段。Archive 按域名签名，空间名用于配置校验，仍需实际确认域名绑定。图片规则验证通过后在 Web 顶层开启 `mirror_images: true`。
3. 在隔离空间选未缓存的 SVG、PNG、WAV。记录访问前后的 Stat，按根目录文件名 GET，核对大小、MD5 和原始字节。头像和封面检查格式与尺寸。禁用测试回源后复读已落存文件并导出两版，确认未缓存素材缺失时源码仍可读。HTTP 200 可能是占位图。
4. 同时省略 `image_domain` 和两个 `asset_*` 字段时沿用 Fetch。回退前停止新发布，核对新增版本，按源码回填并验证旧路径素材和缺件状态，再关闭图片开关并撤下这三个字段。直接撤下会令仅存于新空间的素材无法读取。保留旧对象、表及增量记录。

## 元数据与回执

Executor 使用发布令牌向 `PUT /internal/v1/catalog/projects/{projectId}/publications/{publicationId}` 提交白名单元数据和指标（`result=metadata`），或用 `gone` 记录不可见状态。沿用请求字段 `repoId=scratch-{projectId}`。同一次提交重试时复用 publicationId 和请求体，用同路径 GET 查询回执。源码、缩略图和原始响应不能放在此请求中。常规任务不额外采集作者资料和评论，双空间模式下回执带 `mirrorImages=true`，元数据事务保存作者身份，Executor 跳过头像补采。

Archive 将脱敏后的 JSON 存到 `projects/{project_id}/metadata/{UTC时间}-{sha256}.json`，随后提交数据库事务。保留 mirror 的作品身份、可见性、回执和观察记录。元数据事务更新作品标题、作者、介绍、说明、改编关系及创建和分享时间。仅修改这些字段不新增源码版本。完整指标随元数据保存在 Kodo。同一次写入还更新 `archive.projects` 的浏览量、点赞数、收藏数、被改编数和指标采集时间，单独更新计数不会改变源码版本或修订号。新观察仅保留快照引用、头像补采提示和 Discovery 使用的 views、loves、favorites。Web 只读 archive.projects 和 archive.project_versions。作品状态与观察时间在同一事务更新。迟到的元数据不会恢复已经下架的作品。读方通过 `GET /internal/v1/catalog/projects/{projectId}/metadata` 读取最新已提交的公开快照。Archive 核验长度与摘要，无公开快照返回 404。

## 一次归档

以下路径相对于 `/internal/v1/works/{project_id}`，使用 Bearer 认证。POST 请求体为 JSON。成功返回 200。

| 方法与路径 | 调用方 | 行为 |
| --- | --- | --- |
| PUT 根路径 | Executor | 创建或复用作品，返回当前状态、revision、operation 和缺件 |
| GET 根路径 | 读方 | 只查询，无记录返回 404 |
| POST /assets | Executor | 提交 1 至 64 个去重的 md5ext，复用或抓取，返回失败项。镜像模式仅处理当前缺件清单中的名称，新版按需素材跳过抓取 |
| POST /source | Executor | 提交 format、version 和 size，返回 stored 或 upload。upload 含 id、endpoint、key 和 token |
| POST /publish | Executor | 提交下述归档结果，核验对象并有条件更新当前指针 |
| POST /repair | Executor | 提交 version 和 name，只修复当前版本缺件 |
| GET /versions?marker= | 读方 | 按摘要升序列出数据库中已登记的版本，每页最多 100 条，返回 version、format、uploaded_at，大小在单版接口读取。使用响应 marker 续页 |
| GET /versions/{sha256} | 读方 | 获取本次读取的短期签名 URL、format、大小和首次归档时间 |
| GET /versions/{sha256}/assets/{md5ext} | Discovery | 核对当前版本、源码引用与主空间素材摘要，未在主空间确认的按需素材返回 false，不触发镜像抓取。返回布尔值，404 也视为未确认 |
| POST /files | 读方 | 按 1 至 64 个素材名批量取签名地址。按需文件返回 `on_demand=true`，大小未知，不触发抓取 |
| GET /images/{kind} | Web | `avatar` 用用户 ID，`thumbnail` 用作品 ID，返回短期签名地址 |

1. 一次任务使用稳定的 operation。重试时若当前 operation 与本次一致，直接返回已提交结果。
2. 计算原始文件字节的完整小写 SHA256。同版且完整、元数据未变则结束。同版缺件仅同步缺项。新版按下表提取外部素材，排序去重。PUT 返回 `mirror_enabled=true` 时新版跳过素材同步，仍提交所有引用供 Archive 校验。
3. 对新源码申请上传。获得 upload 时以 multipart 表单将 token、key、file 发往指定 HTTPS endpoint。只允许向该临时键写入指定大小的源码。不得向上传域名发送 Archive 服务令牌。
4. 提交 operation、revision、format、version、size、title、author、modified_at、assets。上传过临时对象时携带 upload 字段，值为凭证 id。新版 assets 包括成功和失败的素材，零素材传空数组。Archive 只持久化缺件和计数。版本冲突返回 409，重新读取状态，禁止无条件覆盖。
5. Discovery 继续使用 `POST /internal/v1/catalog/current-versions/batch-read`，每批最多 64 个不同的正整数 ID。返回顺序与请求一致，缺件包含原因。

## 文件和历史语义

同一作品的不同版本可以使用不同格式。当前行保存 format，历史读取按版本索引的 format 定位对象。申请上传与发布均须提供下表中的 format。Archive 核对原始文件与声明的格式，格式不符或引用清单不一致返回 400。源码最大 64 MiB。

| 输入 | format | Kodo 后缀 | 素材和原生下载 |
| --- | --- | --- | --- |
| Scratch 1 二进制 | `scratch1_binary` | `.sb` | 素材内嵌，原样返回 .sb |
| Scratch 2 压缩包 | `sb2_zip` | `.sb2` | 素材内嵌，原样返回 .sb2 |
| Scratch 2 JSON | `scratch2_json` | `.sb2.json` | 提取画笔层、造型、文字层和声音，导出时重新编号并组装 .sb2 |
| Scratch 3 JSON | `scratch3_json` | `.json` | 提取造型和声音，导出时组装 .sb3 |

- 正式源码键为 `projects/{project_id}/{sha256}{后缀}`，旧 Fetch 素材键为 `assets/{md5ext}`。两者都先校验临时对象，再以禁止覆盖方式移动。只对临时对象配置清理，不能按整个业务前缀过期。
- 作品基础字段变化会递增 revision。遇到 409 时重新读取当前状态和元数据，避免旧任务覆盖新标题。
- 发布只核验目标源码对象。Archive 在一条 SQL 中校验 revision、插入版本并更新当前指针。只有首次插入才递增 versionCount。Web 按索引分页查询，无需列举 Kodo 对象。单个素材下载可复用已校验的源码引用清单，仍逐次核对素材归属和可用性。
- 历史列表记录源码首次归档的时间，存量回填使用对象上传时间。新上传后数据库提交失败时，重试可复用已验证对象，成功提交后才可查询该版本。A → B → A 后当前版本为 A，版本数为 2，A 的首次归档时间不变。
- 已索引的源码按版本签发读取地址，仍检查对象状态和大小。Web 在读取时校验 SHA-256，导出复用解析清单时读取的源码。按需素材在两分钟内限并发预取，已存素材在流式写出前若签名剩余不足 15 秒，则按同一版本和文件名重新申请一次。离线回填仍逐个核验对象摘要。历史缺件表示读取时的情况，不还原当时的缺件状态。完整导出需校验所有素材，缺件时拒绝生成原生作品包。

双空间下有外部引用的新版在 `archive.projects` 标记 `on_demand=true`。当前版本批量查询返回 `onDemand=true` 和 `complete=false`。Discovery 结束源码任务，未访问素材不派补件。无外部引用的源码仍可直接完整归档。读取优先复用主空间已校验素材，其余由 Web 从素材域名 GET 并核验 MD5。每次导出重新核验，结果仅对当次请求有效。未落存的素材可能随上游下架而丢失。

真实 Kodo 权限、落存和性能仍需在隔离空间验证。存量迁移及回滚见[数据库迁移说明](../采集与归档数据库迁移.md)。

## 可执行示例

启动 Archive 后，在隔离空间选择未使用的作品 ID，设置上述两种令牌，用 Bash 和 Python 3 运行[示例](../../examples/archive/publish.sh)。示例写入公开元数据和零素材 Scratch 3 作品，校验回执、当前版本和版本索引，可重复执行。设置 `VERIFY_DOWNLOAD=1` 连续两次下载并比对源码。双空间环境另选空闲 ID 执行 `MIRROR_DEMO=1 PROJECT_ID=84003 bash examples/archive/publish.sh`，示例发布一项 SVG 引用并检查按需状态。

```sh
ARCHIVE_URL=http://127.0.0.1:8092 PROJECT_ID=84002 bash examples/archive/publish.sh
```

## 本地验证

使用可创建临时数据库的 TEST_DATABASE_URL。测试在隔离库执行，Kodo 和 Scratch 采用测试服务或 SDK 替身。

```sh
go test ./internal/archive/blob ./internal/archive/postgres ./internal/web/query -run TestWork
go test -run 'Mirror|OnDemand' ./internal/archive/... ./internal/web/... ./internal/discovery/...
go test -run Example ./internal/archive/http ./internal/integration/executorarchive
go test -v ./internal/integration/executorarchive
```
