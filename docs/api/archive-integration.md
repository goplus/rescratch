# Scratch 作品归档

作品归档只使用 Kodo。Executor 读取 Scratch 元数据和原始作品文件，直接上传源码。Archive 以固定 Scratch 素材地址调用 Kodo Fetch。Fetch 失败时记录缺件，后续仍使用 Fetch 补齐。Executor 不下载素材，也不接收 Kodo AK/SK。

## 服务准备

- 在隔离数据库应用迁移至 `054_archive_version_counts.sql`，再按 `config/service-grants.sql` 授权。每个作品在 `archive.projects` 有一行当前状态。旧表留存，常规归档不写仓库、提交、文件关系和属性或指标历史。
- 在 `config/rescratch-archive.example.yaml` 中替换示例空间、区域、前缀和私有域名。域名须支持 HTTPS、私有下载和 qhash，服务账号须具有抓取、查验、列举、移动、删除临时对象和签发上传凭证的权限。
- 分开配置 `RESCRATCH_STORAGE_TOKEN` 和 `RESCRATCH_READ_TOKEN`。使用受保护的内部网络。不得记录上传凭证、带签名的地址或 Scratch 项目令牌。
- 该路径不读取原有仓库文件。切换前须离线迁移现存对象与当前指针，逐版本验证下载并安排回滚。不能直接在存量环境切换。

旧版 CLI 的 `repo`、`init`、`pull`、`push` 和 `import` 仍可连接旧协议服务。当前 Archive 不提供通用仓库写入、提交、快照或导入令牌入口。旧附件可通过只读对象接口访问。升级 Executor 前按[开发说明](../开发说明.md)移除旧上传配置。

## 元数据与回执

Executor 使用发布令牌向 `PUT /internal/v1/catalog/projects/{projectId}/publications/{publicationId}` 提交白名单元数据和指标（`result=metadata`），或用 `gone` 记录不可见状态。沿用请求字段 `repoId=scratch-{projectId}`。同一次提交重试时复用 publicationId 和请求体，用同路径 GET 查询回执。源码、缩略图和原始响应不能放在此请求中。常规任务不额外采集作者资料和评论，头像补采需显式启用。

Archive 将脱敏后的 JSON 存到 `projects/{project_id}/metadata/{UTC时间}-{sha256}.json`，随后提交数据库事务。保留 mirror 的作品身份、可见性、回执和观察记录。观察中只存快照引用、头像补采提示以及 Discovery 读取的 views、loves、favorites。读方通过 `GET /internal/v1/catalog/projects/{projectId}/metadata` 读取最新已提交的公开快照。Archive 核验长度与摘要，无公开快照返回 404。

## 一次归档

以下路径相对于 `/internal/v1/works/{project_id}`，使用 Bearer 认证。POST 请求体为 JSON。成功返回 200。

| 方法与路径 | 调用方 | 行为 |
| --- | --- | --- |
| PUT 根路径 | Executor | 创建或复用作品，返回当前状态、revision、operation 和缺件 |
| GET 根路径 | 读方 | 只查询，无记录返回 404 |
| POST /assets | Executor | 提交 1 至 64 个去重的 md5ext，复用或抓取，返回失败项 |
| POST /source | Executor | 提交 format、version 和 size，返回 stored 或 upload。upload 含 id、endpoint、key 和 token |
| POST /publish | Executor | 提交下述归档结果，核验对象并有条件更新当前指针 |
| POST /repair | Executor | 提交 version 和 name，只修复当前版本缺件 |
| GET /versions?marker= | 读方 | 列举已保存源码，即使空页也按响应 marker 翻页，直到 marker 为空 |
| GET /versions/{sha256} | 读方 | 获取本次读取的短期签名 URL、format、大小和上传时间 |
| GET /versions/{sha256}/assets/{md5ext} | Discovery | 核对当前版本、源码引用与素材摘要，不触发抓取。返回布尔值，404 也视为未确认 |
| POST /files | 读方 | 按 1 至 64 个素材名批量取签名地址和大小，不触发抓取 |

1. 一次任务使用稳定的 operation。重试时若当前 operation 与本次一致，直接返回已提交结果。
2. 计算原始文件字节的完整小写 SHA256。同版且完整、元数据未变则结束。同版缺件仅同步缺项。新版按下表提取外部素材，排序去重并分批同步。
3. 对新源码申请上传。获得 upload 时以 multipart 表单将 token、key、file 发往指定 HTTPS endpoint。只允许向该临时键写入指定大小的源码。不得向上传域名发送 Archive 服务令牌。
4. 提交 operation、revision、format、version、size、title、author、modified_at、assets。上传过临时对象时携带 upload 字段，值为凭证 id。新版 assets 包括成功和失败的素材，零素材传空数组。Archive 只持久化缺件和计数。版本冲突返回 409，重新读取状态，禁止无条件覆盖。
5. Discovery 继续使用 `POST /internal/v1/catalog/current-versions/batch-read`，每批最多 64 个不同的正整数 ID。返回顺序与请求一致，缺件包含原因。

## 文件和历史语义

同一作品的不同版本可以使用不同格式。当前行保存 format，历史读取按源码对象后缀识别格式。申请上传与发布均须提供下表中的 format。Archive 核对原始文件与声明的格式，格式不符或引用清单不一致返回 400。源码最大 64 MiB。

| 输入 | format | Kodo 后缀 | 素材和原生下载 |
| --- | --- | --- | --- |
| Scratch 1 二进制 | `scratch1_binary` | `.sb` | 素材内嵌，原样返回 .sb |
| Scratch 2 压缩包 | `sb2_zip` | `.sb2` | 素材内嵌，原样返回 .sb2 |
| Scratch 2 JSON | `scratch2_json` | `.sb2.json` | 提取画笔层、造型、文字层和声音，导出时重新编号并组装 .sb2 |
| Scratch 3 JSON | `scratch3_json` | `.json` | 提取造型和声音，导出时组装 .sb3 |

- 正式源码键为 `projects/{project_id}/{sha256}{后缀}`，素材键为 `assets/{md5ext}`。两者都先校验临时对象，再以禁止覆盖方式移动。只对临时对象配置清理，不能按整个业务前缀过期。
- 标题或作者变化会递增 revision。遇到 409 时重新读取当前状态和元数据，避免旧任务覆盖新标题。
- 发布只核验目标源码对象。当前指针立即更新，列表的 versionCount 由 Archive 后台分页核对，可能短暂滞后。核对中断后会重试，无需重新发布。Web 按作品和 revision 缓存排序后的版本列表，最长一分钟。单个素材下载可复用已校验的源码引用清单，仍逐次核对素材归属和可用性。
- 当前版本由数据库决定。历史列表按不同源码展示，时间为对象上传时间。上传完成但数据库更新失败的源码可能已出现在列表。回到旧源码时复用原有内容，不增加一条切换事件。
- Web 从指定源码重建素材清单。历史缺件表示读取时的情况，不还原当时的缺件状态。完整导出需校验所有素材，缺件时拒绝生成原生作品包。

当前使用 SDK Fetch。镜像回源、真实 Kodo 权限和性能仍需在隔离空间验证。存量迁移及回滚见[数据库迁移说明](../采集与归档数据库迁移.md)。

## 可执行示例

启动 Archive 后，在隔离空间选择未使用的作品 ID，设置上述两种令牌，用 Bash 和 Python 3 运行[示例](../../examples/archive/publish.sh)。示例写入公开元数据和零素材 Scratch 3 作品，校验回执与当前版本，可重复执行。

```sh
ARCHIVE_URL=http://127.0.0.1:8092 PROJECT_ID=84002 bash examples/archive/publish.sh
```

## 本地验证

使用可创建临时数据库的 TEST_DATABASE_URL。测试在隔离库执行，Kodo 和 Scratch 采用测试服务或 SDK 替身。

```sh
go test ./internal/archive/blob ./internal/archive/postgres ./internal/web/query -run TestWork
go test -run Example ./internal/archive/http ./internal/integration/executorarchive
go test -v ./internal/integration/executorarchive
```
