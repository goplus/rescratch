# Web Server 健康检查 API

实现依据：[handler](../../../internal/web/http/project.go)、[启动装配](../../../cmd/rescratch-web/main.go)。通用响应头和错误格式见 [API 入口](../README.md)。健康接口无 `/api/v1` 前缀，不要求认证。

## 存活检查（GetLiveness）

```text
GET /health/live
```

无必需参数及请求正文，成功 `200`：

```json
{"status": "ok"}
```

仅表示进程可处理请求，不查询数据库，不保证业务查询、文件存储或 Sync 正常。

```bash
curl 'http://127.0.0.1:8080/health/live'
```

| HTTP | code | 说明 |
| --- | --- | --- |
| 405 | `METHOD_NOT_ALLOWED` | 非 GET 请求，响应带 Allow: GET |

## 查询依赖就绪检查（GetReadiness）

```text
GET /health/ready
```

无必需参数及请求正文。检查当前装配的 `ProjectReader.Check`、`HistoryReader.CheckHistory`、`ExportReader.CheckExport` 和 `ArchiveEventsReader.CheckArchiveEvents`，共用最多 3 秒上下文。可用时返回 `200`：

```json
{"status": "ok"}
```

不可用时返回 `503`：

```json
{
  "code": "SERVICE_UNAVAILABLE",
  "message": "project storage is unavailable",
  "requestId": "00000000-0000-4000-8000-000000000001"
}
```

| 模式 | 实际检查范围 |
| --- | --- |
| postgres | 对作品、历史、导出清单和最近收录执行无结果检查，验证连接、必要表列和读取权限 |
| fixture | 检查基础样例读取上下文，JSON 在启动时已加载和验证，探针只调用 `ProjectReader.Check` |

PostgreSQL 模式启动时也验证依赖；未就绪会退出，此时健康端点尚未监听。运行后查询依赖失效时，readiness 返回 HTTP 503。

运行中的成功探针结果缓存 5 秒，失败（包括服务端 3 秒检查超时）缓存 1 秒，同一 handler 的并发探针共用一次检查；缓存内响应可能短暂滞后于数据库实际状态。客户端取消或客户端期限不进入缓存。依赖检查 panic 时清理缓存占位项并唤醒等待者，后续探针可重新检查。启动检查仍立即执行，不依赖此缓存。

readiness 不检查全部十四张表、Git 发布、Kodo 文件、采集任务或下游转换。结合 X-Rescratch-Data-Source 判断数据来源，fixture 的 200 不能当作真实归档链路就绪。

生产 Web 的就绪探针检查作品、历史、导出和最近收录所需的数据库查询。最近收录探针验证 archive.project_versions 的读取权限。迁移 `058` 创建的查询索引需按部署手册安装。archive 不可用时探针仍可能返回 200，文件下载和导出会失败。Sync 不可用时仍可查询已归档的作品。内容预览 handler 不挂载健康检查和业务查询路由。

在 `fixture.path` 模式，阶段二路由已注册，合法历史/版本/文件请求因没有 HistoryReader 返回 503；readiness 可同时返回 200。这个组合表示基础离线样例可用、阶段二依赖未装配，不是数据库故障。

```bash
curl -i 'http://127.0.0.1:8080/health/ready'
```

| HTTP | code | 说明 |
| --- | --- | --- |
| 405 | `METHOD_NOT_ALLOWED` | 非 GET 请求 |
| 503 | `SERVICE_UNAVAILABLE` | Check 失败、超时或上下文取消 |

健康接口当前不校验查询字符串，调用时省略即可；业务参数规则见 [项目查询](projects.md)。示例 requestId 为占位值。
