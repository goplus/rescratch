# 用户与作品评论 API

接口只读本地归档。通用响应头、读取模式和错误对象见 [API 入口](../README.md)。用户 ID、作品 ID 和评论 ID 是十进制正整数，最大为 `9223372036854775807`。各接口接受 `GET`，无请求正文。

## 作者列表

`GET /api/v1/users?limit=20` 按用户 ID 升序列出已建立主页且拥有至少一个本地 `active` 作品的作者。每名作者只出现一次，`projectCount` 包含仅收录元数据的作品。仅有评论的用户仍可通过评论进入主页，不出现在作者列表。

```json
{"items":[{"userId":22,"username":"creator_demo","projectCount":3}],"limit":20}
```

`limit` 默认为 20，范围 1 至 200。将 `nextMarker` 原样作为下一页的 `marker`，末页省略。非法参数返回 400 `INVALID_ARGUMENT`，无效或跨接口游标返回 400 `INVALID_MARKER`。

## 用户资料与头像

```text
GET /api/v1/users/{userId}
GET /api/v1/users/{userId}/avatar
```

用户须存在于本地用户表，并且是至少一个 `active` 作品的作者或评论者。这两个接口均不接受查询参数。

```json
{
  "userId": 22,
  "username": "creator_demo",
  "avatarPath": "/api/v1/users/22/avatar",
  "projectCount": 3
}
```

`projectCount` 统计作者的本地 `active` 作品，包含仅有元数据的作品。作品列表使用 [`GET /api/v1/projects?authorId=22&status=active`](projects.md#查询项目列表listprojects)。仅发表过评论的用户可以返回 `projectCount: 0`。开启 `mirror_images` 后，可见用户按 ID 提供头像路径，访问时校验 90×90 图片。关闭时若没有可用的本地头像引用则省略 `avatarPath`。

头像响应 `200` 返回经验证的 PNG、JPEG 或 GIF，分别使用 `image/png`、`image/jpeg` 或 `image/gif`。头像上限为 2 MiB，单边不超过 4096 像素，总像素不超过 4,194,304。仅业务 API 提供头像，完整解码校验通过后以 `inline` 返回。使用对象 SHA256 作为强 `ETag`，`If-None-Match` 匹配有效头像引用时返回 `304`。头像在资料响应后丢失或变得不可用时，头像请求可返回错误。

## 一级评论

```text
GET /api/v1/projects/{projectId}/comments?limit=20
```

仅 `active` 作品开放评论接口。一级评论按 `createdAt`、`commentId` 倒序。每条包含发言人、可选头像路径及作品作者标记。仅首页返回 `collectedCommentCount`，统计作品的本地一级评论总数，跨轮累计可超过 80 条。

```json
{
  "items": [
    {
      "commentId": 501,
      "author": {"userId": 21, "username": "reader_demo"},
      "content": "第三关怎么过？",
      "createdAt": "2026-12-10T10:30:00Z",
      "isProjectAuthor": false
    }
  ],
  "collectedCommentCount": 1,
  "limit": 20
}
```

## 互动趋势

`GET /api/v1/projects/{projectId}/trends?days=7` 只查询 `active` 作品。`days` 默认 7，可选 7、30、90。返回 `projectId`、`timeZone`（`Asia/Shanghai`）、`days` 及从早到晚的 `points`，含今天。每天取最后一次有指标的观察，对应历史区间提供点赞、收藏和浏览量总数。无采样日时间和值均为 `null`，单项缺失不影响其他项，零值保留。

单个采样点示例

```json
{"date":"2026-12-10","sampledAt":"2026-12-10T18:20:00+08:00","loves":114,"favorites":0,"views":1250}
```

## 分页与错误

评论列表支持 `limit` 和 `marker`，拒绝未知或重复参数。`limit` 默认 20，范围为 1～200。首页省略 `marker` 或传空值。后续请求沿用 `nextMarker`，游标绑定作品、讨论范围和排序，`limit` 可调整。末页省略 `nextMarker`。合法的空结果为 `200`，`items` 为 `[]`。数据在翻页期间可能变化。

| HTTP | code | 条件 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT` | 非法 ID 或查询参数 |
| 400 | `INVALID_MARKER` | 非法游标，或游标属于其他作品或讨论范围 |
| 404 | `USER_NOT_FOUND` | 用户不存在或没有公开关联 |
| 404 | `AVATAR_NOT_FOUND` | 用户头像不可访问、对象缺失或图像未通过验证 |
| 404 | `PROJECT_NOT_FOUND` | 作品不存在或状态为 `gone` / `error` |
| 405 | `METHOD_NOT_ALLOWED` | 使用了 `GET` 之外的方法 |
| 500 | `INTERNAL_ERROR` | 未归类的服务端错误 |
| 503 | `SERVICE_UNAVAILABLE` | 数据库或 Archive 不可用。离线 fixture 模式仅提供作品列表与详情 |

```json
{
  "code": "PROJECT_NOT_FOUND",
  "message": "project not found",
  "requestId": "f2d05434-c26c-40fc-b249-aad651ca402a"
}
```
