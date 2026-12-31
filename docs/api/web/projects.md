# 项目查询 API

当前实现 ListProjects、GetProject。代码依据：[DTO](../../../api/web/project.go)、[路由和参数处理](../../../internal/web/http/project.go)、[PostgreSQL 只读查询](../../../internal/web/query/postgres.go)。通用响应头、读取模式及错误对象见 [API 入口](../README.md)。

## 实体

### ProjectListItemResponse

| 字段 | JSON 类型 | 必定返回 | 说明 |
| --- | --- | --- | --- |
| `projectId` | integer(int64) | 是 | Scratch 项目 ID |
| `title` | string | 否 | 当前标题；未知省略，已知空字符串保留 |
| `authorUsername` | string | 否 | 最近确认的作者名 |
| `authorId` | integer(int64) | 否 | 可访问的本地作者主页对应的用户 ID |
| `authorAvatarPath` | string | 否 | 本地头像路径，见[用户与评论](discussion.md) |
| `status` | string | 是 | `active` / `gone` / `error`，最近上游检查状态 |
| `currentVersion` | object | 否 | [ProjectVersionResponse](#projectversionresponse)，未存源码时省略 |
| `versionCount` | integer(int64) | 是 | 不同源码内容版本数，A→B→A 为 2。与当前版本在同一事务更新 |
| `lastObservedAt` | string(date-time) | 否 | 最近观察时间 |
| `thumbnailPath` | string | 否 | 当前属性有归档缩略图时返回本 API 路径；调用说明见[文件与预览](files.md) |

active 只表示上游元数据可访问，不表示源码/素材完整；gone 表示最近上游元数据返回 404 或已确认作品非公开；error 表示最近上游检查失败。gone/error 的已收录元数据仍可通过本 API 返回 200。

### ProjectResponse

详情从 `archive.projects` 读取基础字段，从最新元数据观察读取互动计数，无需读取 Kodo 快照。详情不返回列表专用 versionCount，也不暴露原始元数据或 Kodo key。

| 字段 | JSON 类型 | 必定返回 | 说明 |
| --- | --- | --- | --- |
| `projectId` | integer(int64) | 是 | Scratch 项目 ID |
| `status` | string | 是 | `active` / `gone` / `error` |
| `title` | string | 否 | 当前标题 |
| `description` | string | 否 | 作品介绍 |
| `instructions` | string | 否 | 操作说明 |
| `authorUsername` | string | 否 | 最近确认的作者名 |
| `authorId` | integer(int64) | 否 | 与列表字段含义相同 |
| `authorAvatarPath` | string | 否 | 与列表字段含义相同 |
| `remixParentId` | integer(int64) | 否 | 直接改编来源，允许本地未收录 |
| `remixRootId` | integer(int64) | 否 | 改编根作品，允许本地未收录 |
| `createdAt` | string(date-time) | 否 | 上游创建时间 |
| `sharedAt` | string(date-time) | 否 | 上游分享时间 |
| `firstSeenAt` | string(date-time) | 否 | 首次元数据成功的观察时间 |
| `lastObservedAt` | string(date-time) | 否 | 最近观察时间 |
| `currentVersion` | object | 否 | 当前源码版本；尚无源码时省略 |
| `metrics` | object | 否 | [ProjectMetricsResponse](#projectmetricsresponse)，无快照时省略 |
| `thumbnailPath` | string | 否 | 当前归档缩略图路径，生成规则同列表 |

### ProjectVersionResponse

| 字段 | JSON 类型 | 必定返回 | 说明 |
| --- | --- | --- | --- |
| `versionId` | string | 是 | 原始项目文件 SHA-256，不是 Git commit |
| `format` | string | 是 | `scratch3_json` / `scratch2_json` / `sb2_zip` / `scratch1_binary` / `unknown` |
| `byteSize` | integer(int64) | 是 | 原始字节数 |
| `firstObservedAt` | string(date-time) | 是 | 首次观察该内容的时间 |
| `sourceModifiedAt` | string(date-time) | 否 | 当前版本最近成功观察中的上游 modified |
| `assetCount` | integer(int32) | 是 | 不同引用素材数，含缺件 |
| `missingAssetCount` | integer(int32) | 是 | 当前不可用素材数 |
| `onDemand` | boolean | 否 | 源码已保存，外部素材按需读取。此时 complete 为 false，未检查的素材不计入缺件 |
| `complete` | boolean | 是 | 业务库登记的当前完整性；不表示 Git 发布已验证 |

### ProjectMetricsResponse

| 字段 | JSON 类型 | 必定返回 | 说明 |
| --- | --- | --- | --- |
| `observedAt` | string(date-time) | 是 | 当前指标区间的来源观察时间，不是请求时间 |
| `views` | integer(int64) | 否 | 浏览数 |
| `loves` | integer(int64) | 否 | 喜欢数 |
| `favorites` | integer(int64) | 否 | 收藏数 |
| `remixes` | integer(int64) | 否 | 改编数 |
| `comments` | integer(int64) | 否 | 上游评论计数，未采到则省略。本地收录数量见[评论列表](discussion.md#一级评论) |

未知指标省略，真实 0 返回 0。可空字符串同样区分未知和已知空字符串。

## API

### 查询项目列表（ListProjects）

```text
GET /api/v1/projects
```

查询参数：

| 参数 | 类型 | 必填 | 默认/限制 | 说明 |
| --- | --- | --- | --- | --- |
| `q` | string | 否 | 去首尾空白后最多 512 个 UTF-8 字节 | 标题不区分大小写的字面子串；同时匹配十进制 ID 完整文本。空值等同省略，% 和 _ 不是通配符 |
| `status` | string | 否 | active / gone / error | 与 q 同时过滤，空值等同省略；partial 不是上游状态，不接受 |
| `authorId` | integer(int64) | 否 | 正整数 | 按作品记录中的作者 ID 过滤，与其他参数同时生效。作者主页使用 `authorId=22&status=active`，包含仅有元数据的作品 |
| `source` | string | 否 | complete / on_demand / partial / unarchived | 当前源码完整、按需读取、缺件或尚未归档 |
| `sort` | string | 否 | 默认 id，可选 observed | ID 升序或最近观察降序 |
| `limit` | integer | 否 | 默认 50，1～200 | 显式空值、符号或小数无效，不静默截断 |
| `marker` | string | 否 | 最多 4096 字符 | 首次省略或为空，后续原样使用 nextMarker |

没有请求正文。不接受未知参数、重复键或无效 URL 查询编码。

- 只查询本地已收录元数据，不触发 Scratch 搜索；首次即 404、未建项目的样本不在列表中。
- 默认按 projectId 升序。按最近观察排序时，时间相同的作品按 ID 升序，未知时间排在末尾。游标绑定 `q`、`status`、`source`、`sort` 和 `authorId` 中生效的条件，翻页可调整合法的 `limit`。
- 省略 `authorId` 时兼容旧游标。仅绑定 `q` 和 `status` 的旧游标在新增源码筛选时从原 ID 之后继续，改用观察排序时从该排序首页开始。
- 末页省略 nextMarker。分页不是固定时间点快照，并发新增低 ID 或改变过滤字段后需要从首页刷新。

成功 `200`：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `items` | ProjectListItemResponse[] | 当前页，空结果返回 [] |
| `limit` | integer | 生效的页大小 |
| `nextMarker` | string，可省略 | 有下一页才返回 |

请求示例（显式 fixture 模式）：

```bash
curl 'http://127.0.0.1:8080/api/v1/projects?q=game&status=active&limit=1'
```

响应示例：

```json
{
  "items": [
    {
      "projectId": 100,
      "title": "Fixture: Complete Game",
      "authorUsername": "fixture-author",
      "status": "active",
      "currentVersion": {
        "versionId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "format": "scratch3_json",
        "byteSize": 1024,
        "firstObservedAt": "2026-12-02T00:00:00Z",
        "assetCount": 2,
        "missingAssetCount": 0,
        "complete": true
      },
      "versionCount": 2,
      "lastObservedAt": "2026-12-02T02:00:00Z"
    }
  ],
  "limit": 1,
  "nextMarker": "eyJ2IjoyLCJhZnRlcklkIjoxMDAsInEiOiJnYW1lIiwic3RhdHVzIjoiYWN0aXZlIn0"
}
```

后续请求原样携带 nextMarker 并保持 `q=game&status=active`。空结果为：

```json
{"items": [], "limit": 50}
```

错误码：

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT` | 未知或重复参数、无效查询编码、q 非 UTF-8 或超长、非法 `status`、`source`、`sort`、`authorId` 或 `limit` |
| 400 | `INVALID_MARKER` | 游标超长、解码/内部值无效或过滤条件不一致 |
| 405 | `METHOD_NOT_ALLOWED` | GET 之外的方法 |
| 500 | `INTERNAL_ERROR` | 查询或解码发生未归类错误，响应不含原始错误信息 |
| 503 | `SERVICE_UNAVAILABLE` | 已确认查询依赖不可用或查询超时 |

### 获取项目详情（GetProject）

```text
GET /api/v1/projects/{projectId}
```

路径参数：

| 参数 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `projectId` | integer(int64) | 是 | 十进制数字，1～9223372036854775807，不接受符号或小数 |

不支持查询参数，没有请求正文。成功 `200 ProjectResponse`，没有源码或指标快照时省略对应字段。

历史记录仍可包含 `authorUsername`。只有可访问的本地用户资料才生成 `authorId`，客户端据此提供主页链接。作品处于 `gone` 或 `error` 时隐藏评论入口。

请求示例：

```bash
curl 'http://127.0.0.1:8080/api/v1/projects/100'
```

响应示例（fixture）：

```json
{
  "projectId": 100,
  "title": "Fixture: Complete Game",
  "description": "Offline example, not a real Scratch archive.",
  "instructions": "Click the green flag.",
  "authorUsername": "fixture-author",
  "firstSeenAt": "2026-12-02T00:00:00Z",
  "lastObservedAt": "2026-12-02T02:00:00Z",
  "status": "active",
  "currentVersion": {
    "versionId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "format": "scratch3_json",
    "byteSize": 1024,
    "firstObservedAt": "2026-12-02T00:00:00Z",
    "assetCount": 2,
    "missingAssetCount": 0,
    "complete": true
  },
  "metrics": {
    "observedAt": "2026-12-02T02:00:00Z",
    "views": 0,
    "loves": 10
  }
}
```

其中 views=0 返回，未知 comments 省略。只有元数据的项目 ID 400 返回：

```json
{"projectId": 400, "title": "Fixture: Metadata Only", "status": "error"}
```

错误码：

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT` | projectId 非正 int64，或出现任何查询参数 |
| 404 | `PROJECT_NOT_FOUND` | 本地尚未收录；已有项目上游 gone 仍可返回 200 |
| 405 | `METHOD_NOT_ALLOWED` | GET 之外的方法 |
| 500 | `INTERNAL_ERROR` | 查询或解码发生未归类错误，响应不含原始错误信息 |
| 503 | `SERVICE_UNAVAILABLE` | 已确认查询依赖不可用或查询超时 |

## 当前限制

历史与版本查询见[版本历史](versions.md)，原文件、素材和缩略图读取见[文件与预览](files.md)，ZIP 见[单版本导出](export.md)。Git commit 映射、Storage 生产适配与真实客户端联调仍待接入；未注册路径返回 `404 ROUTE_NOT_FOUND`。本页成功示例来自[固定样例](../../../testdata/web/projects.json)，启动见[开发说明](../../开发说明.md#9-web-server-第一阶段)。
