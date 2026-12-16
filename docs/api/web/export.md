# 单版本导出 API

供 CLI 或页面下载一个固定源码版本的 ZIP 归档或原生 Scratch 作品。实现：[请求处理](../../../internal/web/http/export.go)、[清单查询](../../../internal/web/query/export.go)、[打包与摘要](../../../internal/web/export/zip.go)。通用错误及响应头见 [API 入口](../README.md)。

```text
GET /api/v1/projects/{projectId}/versions/{versionId}/export
```

| 参数 | 位置/类型 | 说明 |
| --- | --- | --- |
| projectId | 路径，正 int64 | 已收录项目 |
| versionId | 路径，string | 小写 SHA-256，完整 64 位或至少 8 位唯一前缀 |
| historyId | 查询，正 int64，可选 | 导出指定观察时的快照及缺件，省略时选该版本当前快照 |
| format | 查询，string，可选 | 默认 `zip`，可选 `scratch`；显式空值无效 |
| allowIncomplete | 查询，boolean，可选 | 默认 false，仅接受 true 或 false；显式空值无效 |

无请求正文。不接受未知、重复查询参数，路径和前缀校验沿用 [版本查询](versions.md)。非 GET（含 HEAD）返回 405。

## 原生 Scratch 作品

在「版本与文件」的导出菜单中选择 Scratch 作品，或执行 `rescratch export 382035329 --format scratch`。服务按所选快照的源码格式决定扩展名，不跨代转换。省略 `format` 或指定 `--format zip` 仍下载归档包。

```bash
curl --fail --remote-name --remote-header-name 'http://127.0.0.1:8080/api/v1/projects/1000/versions/aaaaaaaa/export?format=scratch&historyId=7'
```

| 源码 | 文件 | 内容 |
| --- | --- | --- |
| `scratch3_json` | `.sb3` | 根目录保留原始 `project.json` 和按 MD5 命名的素材 |
| `scratch2_json` | `.sb2` | 还原画笔、造型、文字图层和声音的素材编号，图片和声音分别从 0 编号，同名素材只写一次。缺少 `penLayerMD5` 或 `tempoBPM` 时分别补 `null` 或 `60` |
| `sb2_zip` | `.sb2` | 原件字节 |
| `scratch1_binary` | `.sb` | 原件字节，`application/octet-stream` |

由 Scratch 2 JSON 还原时，导出副本中的 `penLayerMD5`、`baseLayerMD5`、`textLayerMD5` 和声音 `md5` 指向包内编号文件（如 `0.svg`、`0.wav`），不再表示真实摘要。按 ID 或文件名读取时使用同一份素材。归档中的原始引用及素材摘要校验保持不变；已有 `sb2_zip` 原件不改写。

文件名为 `{projectId}-{versionId前12位}.{扩展名}`。SB2 和 SB3 使用 `application/zip`。原生导出不添加 `source/`，使用独立的弱 ETag。JSON 源码预检上限为 64 MiB，素材逐个读取并校验。原生导出要求素材完整，`allowIncomplete=true` 返回 400，已登记缺件返回 409。遇到不支持的格式或还原失败时仍可选择 ZIP。

## ZIP 归档用法

`rescratch export '382035329~1' --output previous.zip` 下载上一版本。显式传入 `--allow-incomplete` 时，CLI 才发送 `allowIncomplete=true`。使用 `--json` 可以读取输出路径、版本和缺件摘要。

网页在「版本与文件」按所选源码的完整 SHA-256 请求导出。提交前刷新素材状态，作品有缺件时显示数量，用户确认后才发送 `allowIncomplete=true`。浏览器收到完整响应并校验 ZIP 目录和条目 CRC 后保存文件。导出失败时在原页面提示重试。CLI 应先通过 resolve 固定源码版本，再调用导出。

```bash
curl --fail-with-body 'http://127.0.0.1:8080/api/v1/projects/1000/versions/aaaaaaaa/export' --output project.zip
curl --fail-with-body 'http://127.0.0.1:8080/api/v1/projects/1000/versions/aaaaaaaa/export?allowIncomplete=true' --output partial.zip
```

示例仅展示调用形式，不表示样例服务中有对应归档。现有 `fixture.path` 模式没有 ExportReader，合法导出请求返回 503。

| 条件 | HTTP / code | 行为 |
| --- | --- | --- |
| 读取器已装配，有已登记缺件，未允许缺件 | 409 VERSION_INCOMPLETE | 不读取文件正文；即使 If-None-Match 匹配也返回 409 |
| 可以导出且 If-None-Match 匹配 | 304 | 返回本次弱 ETag，无正文，不打开 Storage 对象 |
| 可以导出且无匹配缓存 | 200 | 流式 ZIP，包含原件、可用素材、版本说明及存在的脱敏元数据 |

200 响应头：

```text
Content-Type: application/zip
Content-Disposition: attachment; filename=1000-aaaaaaaaaaaa.zip
ETag: W/"<64位清单SHA-256>"
Cache-Control: private, no-cache
X-Content-Type-Options: nosniff
```

304 也返回 ETag 和 private, no-cache。原件的强 ETag 与 ZIP 的弱 ETag 不是同一个值。条件比较支持弱/强形式和多个完整标签，引号内的逗号属于标签内容；只有整个字段值为 `*` 时才作为通配符。有效清单先检查读取器装配，再判断完整性，最后比较缓存条件。未装配读取器时，完整或缺件清单的普通与条件导出均为 503；项目/版本未找到仍保留对应 404。

## 固定清单、版本说明与布局

每次请求先从 Catalog 固定仓库、提交和当时的缺件，再向 Storage 获取该提交的文件清单。读取正文期间不再查询“当前素材”或 refs。下载中补齐的资源仅影响下一次导出。

`layoutVersion: 1` 的 ZIP 内容：

| 包内路径 | 内容 |
| --- | --- |
| project.json | Scratch 3/2 JSON 原件，逐字节保留，不重新序列化 |
| project.sb2 | sb2_zip 原件，替代 project.json |
| project.sb | scratch1_binary 原件，替代 project.json |
| project.bin | unknown 原件，替代 project.json |
| `<md5ext>` | 可用外部素材，根目录以原上游文件名保存 |
| source/project.json | 脱敏作品元数据。默认取首次观察时有效的记录，指定 `historyId` 时取对应观察的记录。缺少记录时省略 |
| source/version.json | 本服务生成的版本说明，始终存在 |

元数据取 `raw_metadata_snapshots.observed_at <= project_versions.first_seen_at` 的最近记录，同一时刻按来源观察编号排序，截止到该版本首次出现的那条观察。显式指定 `historyId` 时，按该次观察取元数据并保留当时的缺件。该次观察未保存元数据时省略 `source/project.json`。上游 token 必须已由写入方移除；Web 只消费已归档并校验的对象，不接受客户端指定原始元数据或 Kodo key。source/project.json 限制 8 MiB，在写 ZIP 条目前核对大小、摘要并解析为单个 JSON 对象；拒绝任意层级的 project_token 键（含 Unicode 转义），不重新序列化安全的原始字节。这是写入侧脱敏之外的防线，源码和素材仍流式传输，不适用该元数据大小限制。

source/version.json：

```json
{
  "layoutVersion": 1,
  "projectId": 1000,
  "versionId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "format": "scratch3_json",
  "firstObservedAt": "2026-12-03T00:00:00Z",
  "assets": ["0123456789abcdef0123456789abcdef.wav"],
  "missingAssets": [
    {"md5ext": "0123456789abcdef0123456789abcdef.wav", "reason": "missing"}
  ]
}
```

assets 包含全部引用，missingAssets 逐项列出 missing / bad_hash / lost。两者按 md5ext 排序，空值为 []；导出说明反映请求时已固定的素材状态，补件后下一次导出会更新。历史事件的当次缺件保存在 Catalog 观察记录中。包内条目按路径排序，时间戳为 1980-01-01 UTC、权限为 0644，使用 archive/zip 默认的 Deflate 压缩器。路径只允许格式对应的原件路径、两条 source 路径和已校验 md5ext，拒绝重复路径与路径穿越；导出计划仅接受文档列出的五种格式，素材摘要必须为文件名 MD5，源码与元数据为 SHA-256。

弱 ETag 的输入使用固定字段顺序 JSON：layoutVersion、按路径排序的 files（每项 path、hashAlgorithm、contentHash），以及完整版本说明 manifest，再计算 SHA-256。只使用数据库登记的内容身份，不读对象正文；blobId、物理地址和 ZIP 编码细节不参与。素材补齐时，即使源码 hash 不变，文件清单与缺件说明变化仍生成新 ETag 和新包。

## 失败与当前对接状态

| HTTP | code | 条件 |
| --- | --- | --- |
| 422 | UNSUPPORTED_PROJECT_FORMAT | 未知源码格式无法导出原生作品 |
| 422 | PROJECT_CONVERSION_FAILED | JSON 超限、结构错误或素材引用与清单不符 |
| 400 | INVALID_ARGUMENT | 非法 ID/hash、format、allowIncomplete 或查询参数 |
| 404 | PROJECT_NOT_FOUND / VERSION_NOT_FOUND | 项目或源码版本不存在 |
| 404 | HISTORY_NOT_FOUND | 指定的历史事件不存在或与作品、源码版本不匹配 |
| 409 | AMBIGUOUS_VERSION_PREFIX | 前缀不唯一 |
| 409 | VERSION_INCOMPLETE | 默认不允许缺件导出 |
| 409 | HISTORY_SNAPSHOT_UNAVAILABLE | 指定的旧观察无法确定素材状态 |
| 500 | `INTERNAL_ERROR` | 导出查询或打开对象时发生未归类错误，响应不含原始错误信息 |
| 503 | SERVICE_UNAVAILABLE | 查询或文件读取器未装配、查询依赖已确认不可用、引用不一致或对象未验证 |
| 503 | SERVICE_UNAVAILABLE + `details.reason=ARCHIVED_OBJECT_LOST` | 已登记可读对象在 Storage 中丢失 |

已登记可读对象丢失按存储故障处理，不当作允许缺件的省略项。打开首个对象时确认存储不可用且响应尚未输出时返回 503；输出后失败中断下载，不追加 JSON，不写完整 ZIP 中央目录。打包逐文件核对原始大小与 SHA-256/MD5；数据伴随读取校验错误、长度或摘要不符都不能完成 ZIP。客户端须先写临时文件，完整校验 ZIP（含结束目录及各条目 CRC）后再发布目标文件。

元数据定位仍最多 10 秒；正文使用单独的 30 秒空闲超时和逐次网络写入期限，沿用 [文件读取](files.md) 的取消语义。配置本地 Storage 或 Kodo 后，命令行入口会装配同一套文件读取器。
