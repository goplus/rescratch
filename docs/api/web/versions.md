# 版本历史与源码版本 API

供历史页面与 CLI 选择版本。实现依据：[DTO](../../../api/web/history.go)、[HTTP 参数处理](../../../internal/gitserver/web/history.go)、[PostgreSQL 查询](../../../internal/gitserver/catalog/read/history.go)。通用响应头及错误格式见[API 入口](../README.md)。

`projectId`、`historyId` 是正 int64 十进制数。`versionId` 是原始源码字节的小写 SHA-256，可传完整 64 位或至少 8 位的唯一前缀。非法路径参数返回 `400 INVALID_ARGUMENT`，匹配多个不同源码版本返回 `409 AMBIGUOUS_VERSION_PREFIX`。所有接口仅支持 GET，无请求正文，未知或重复查询参数返回 400。

下面的 ID、hash 和时间来自自动化测试的合成场景，不表示生产数据库已有这些项目。当前命令行 `-fixture` 没有装配历史 reader；这些路由仍已注册，合法请求返回 `503 SERVICE_UNAVAILABLE`，不是 404。参数和方法校验仍正常执行。fixture 的 `/health/ready` 只检查基础样例 reader，仍可返回 200，不能据此判断历史或文件能力已就绪。

## 实体

### VersionHistoryItemResponse

| 字段 | JSON 类型 | 说明 |
| --- | --- | --- |
| `historyId` | integer(int64) | 一次内容切换的身份 |
| `versionId` | string | 切换到的完整源码 SHA-256 |
| `previousVersionId` | string，可省略 | 切换前源码，首次省略 |
| `observedAt` | string(date-time) | 切换观察时间，排序第一关键字 |
| `sourceModifiedAt` | string(date-time)，可省略 | 本次切换观察的上游 modified |
| `reason` | string | `first_seen` / `content_changed` / `content_reverted` |
| `observedComplete` | boolean 或 null | 当次观察的文件是否完整，旧记录未保存时为 null |

A→B→A 有三条事件、两个源码内容版本；`historyId` 不能替代 `versionId`。事件按 `(observedAt DESC, observationId DESC)` 排序，第二项取触发切换的观察 ID，不用历史事件的插入 ID 判断观察先后。observationId 仅用于内部排序与不透明游标，不作为事件 DTO 字段返回。

### ProjectHistoryDetailResponse

| 字段 | JSON 类型 | 说明 |
| --- | --- | --- |
| `projectId` | integer(int64) | 作品 ID |
| `event` | VersionHistoryItemResponse | 选中的历史事件 |
| `runId` | string(uuid) 或 null | 触发事件的运行，直接导入时为 null |
| `attributes` | object，可省略 | 事件时间点的 title、description、instructions、thumbnailPath |
| `metrics` | object，可省略 | [ProjectMetricsResponse](projects.md#projectmetricsresponse)，事件时间点有效的指标 |
| `missingAssets` | object[] 或 null | 当次观察的缺件。确认无缺件为 []，旧记录未保存时为 null |

新发布记录从当次观察读取属性和指标。旧记录的属性、指标区间使用 `[validFrom, validTo)`。没有历史值时省略，不用当前值补齐。指标 `observedAt` 是选中指标的来源观察时间，可早于内容切换时间；未知计数省略，真实 0 返回 0。历史缩略图路径携带该事件的 historyId。

版本详情、原件、素材和 ZIP 均支持可选的正整数 `historyId`。传入时固定该观察关联的仓库和提交，作品、版本和事件必须匹配。省略时使用该版本当前可用的快照。仓库快照引入前，源码按留存的对象引用读取，素材按当次观察保存的缺件状态读取。旧记录缺少可确定素材状态的数据时，版本详情、素材和导出返回 `409 HISTORY_SNAPSHOT_UNAVAILABLE`，原始源码仍可按版本读取。

### ProjectVersionDetailResponse

| 字段 | JSON 类型 | 说明 |
| --- | --- | --- |
| `projectId` | integer(int64) | 作品 ID |
| `version` | object | [ProjectVersionResponse](projects.md#projectversionresponse)，该源码当前完整性 |
| `assets` | object[] | 按 md5ext 排序的全部外部素材，包含缺件 |
| `missingAssets` | object[] | 当前缺件及原因，与历史事件的当轮缺件区分 |

assets 每项为：

| 字段 | JSON 类型 | 说明 |
| --- | --- | --- |
| `md5ext` | string | 上游素材名 |
| `status` | string | `ok` / `missing` / `bad_hash` / `lost` |
| `byteSize` | integer(int64)，可省略 | 已登记的对象原始大小 |
| `contentType` | string，可省略 | 可用素材按扩展名白名单得到的 MIME |
| `downloadPath` | string，可省略 | ok 素材的本 API 相对路径，使用完整 versionId |

缺件没有 downloadPath。路径表示该版本引用该素材，正文能否取得还取决于 Storage 装配和对象可用性；已确认对象存储不可用时返回 503，不重定向到 Kodo 或 Scratch。

## 查询版本切换历史

```text
GET /api/v1/projects/{projectId}/versions
```

| 查询参数 | 类型 | 默认/限制 | 说明 |
| --- | --- | --- | --- |
| `date` | string | 可选，YYYY-MM-DD | 按 UTC 当日零点（含）到次日零点（不含）过滤；显式空值无效 |
| `limit` | integer | 默认 50，1～200 | 非整数、显式空值、越界返回 400 |
| `marker` | string | 可选，最多 4096 字符 | 首次省略；后续原样使用 nextMarker |

成功返回 `200`：

```json
{
  "items": [
    {
      "historyId": 100,
      "versionId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "previousVersionId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      "observedAt": "2026-12-02T02:00:00Z",
      "sourceModifiedAt": "2026-12-01T02:00:00Z",
      "reason": "content_reverted",
      "observedComplete": true
    }
  ],
  "limit": 50
}
```

有下一页才返回 nextMarker；翻页保持 projectId、date 一致，可调整合法的 limit。游标绑定资源和日期，包含观察时间及触发观察 ID，损坏或条件不一致返回 `400 INVALID_MARKER`。历史游标已升级为 v2，旧版历史游标返回 INVALID_MARKER，客户端从首页刷新；项目列表游标不受影响。分页不是固定时点的数据库快照，迟到事件归并后应刷新历史。已收录但无历史、当天无切换时返回 `{"items":[],"limit":50}`；项目未收录返回 `404 PROJECT_NOT_FOUND`。

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100/versions?date=2026-12-02&limit=50'
```

## 解析版本引用

```text
GET /api/v1/projects/{projectId}/resolve?rev=
```

| rev | 含义 |
| --- | --- |
| 省略、空串、`~0` | 最新一次内容切换 |
| `~N` | 同样排序下向前 N 次切换，N 为非负 int64 |
| `@hash` | 匹配源码 hash，返回该内容最近一次切换事件 |
| `@{RFC3339时间}` | 不晚于指定时间的最近一次切换，必须包含时间和时区 |

成功返回 `200`：

```json
{
  "projectId": 100,
  "historyId": 200,
  "versionId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "observedAt": "2026-12-02T01:00:00Z"
}
```

```bash
curl --get --data-urlencode 'rev=~1' 'http://127.0.0.1:8080/api/v1/projects/100/resolve'
curl --get --data-urlencode 'rev=@{2026-12-02T09:00:00+08:00}' 'http://127.0.0.1:8080/api/v1/projects/100/resolve'
```

正时区的 `+` 必须 URL 编码。只传日期、非法 hash、负数/溢出 N 返回 `400 INVALID_REVISION`；没有源码事件、超出历史或早于首次观察返回 `404 VERSION_NOT_FOUND`。hash 匹配多个不同内容返回 409，不能因同一源码出现三次就报告前缀冲突。

## 获取历史事件详情

```text
GET /api/v1/projects/{projectId}/history/{historyId}
```

不接受查询参数。成功 `200 ProjectHistoryDetailResponse`。事件不存在、属于其他项目或已因补录归并，返回 `404 HISTORY_NOT_FOUND`，客户端应刷新历史；对应源码内容仍可按 versionId 读取。

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100/history/300'
```

返回的 missingAssets 来自触发事件的观察，已确认的旧采集结果由迁移写回。即使源码 A 的素材随后补齐，第一次 A 的 observedComplete 和 missingAssets 仍保留当时值。

## 获取源码版本详情

```text
GET /api/v1/projects/{projectId}/versions/{versionId}
```

可用 `historyId` 指定历史事件。成功 `200 ProjectVersionDetailResponse`。hash 前缀先唯一解析，再读取同一视图下的源码摘要与素材清单；404 表示没有该版本，409 表示前缀不唯一。

详情查询只读取页面需要的版本摘要与 assets 清单，不生成或解码各素材的对象引用映射，也不查询源码对象引用。文件下载通过独立的原件/单素材查询定位对象，HTTP 响应字段保持上述定义。

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100/versions/bbbbbbbb'
```

## 通用错误

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | INVALID_ARGUMENT / INVALID_MARKER / INVALID_REVISION | 详见各接口参数规则 |
| 404 | PROJECT_NOT_FOUND / VERSION_NOT_FOUND / HISTORY_NOT_FOUND | 项目、版本或事件不存在 |
| 409 | AMBIGUOUS_VERSION_PREFIX | 多个不同源码匹配该前缀 |
| 409 | HISTORY_SNAPSHOT_UNAVAILABLE | 旧观察的素材状态无法确定 |
| 405 | METHOD_NOT_ALLOWED | GET 以外的方法 |
| 500 | `INTERNAL_ERROR` | 版本查询或记录解码发生未归类错误，响应不含原始错误信息 |
| 503 | SERVICE_UNAVAILABLE | 查询读取器未装配、依赖已确认不可用或查询超时 |

## 当前边界

历史详情读取 Catalog 中该次观察保存的属性、指标和缺件。带 `historyId` 的文件请求优先使用该观察记录的仓库和提交。早于固定提交的观察使用当次记录的缺件状态和留存的对象引用，后续补件保留当时的状态。旧观察有固定提交但缺少采集结果时，版本文件详情会用该提交的实际文件清单核对素材引用。没有采集轮次的直接导入同样可以查历史，其 `runId` 为空。
