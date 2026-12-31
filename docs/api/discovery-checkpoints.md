# Discovery 区间检查点模式

使用 `-checkpoints` 显式启用。客户端只访问 Scheduler，凭据来自 YAML 的 `scheduler.token_env`。Core 需支持 [#210](https://github.com/goplus/rescratch/issues/210) 的连续受理、跨组在途互斥、终态保留、幂等 ACK 和旧请求防重。当前主分支的单项接口不能完成该联调。

## 本地验证

在设置 `TEST_DATABASE_URL` 的隔离 PostgreSQL 16 集群执行以下命令。测试创建临时库和模拟 HTTP 服务。

```sh
go test -count=1 ./internal/discovery/... ./cmd/rescratch-discovery -run 'TestScan|TestPlanner|TestCheckpoint|TestRevisit'
```

`TestCheckpointCLI` 从 101 降序提交至 100。模拟 Core 仅受理 101，预期输出 `checkpoint iteration complete received=false submitted=true`，游标停留在 100。生产服务切换前须先对接真实 Core。

## 新库与存量库

新库按[开发说明](../开发说明.md#发现侧本地验证)安装至 061 并重新授权。首次启动按每段最多 100 万个 ID 划分。已使用旧模式的库需要停止新提交、排空原单和事件、停止写入并备份。核对旧归档及补件待办后，由迁移账号在备份副本预演。

```sh
psql -X -v ON_ERROR_STOP=1 "$DATABASE_URL" -c BEGIN \
  -f scripts/backfill-discovery-checkpoints.sql -c ROLLBACK
```

脚本保留旧表，拆分未扫和已扫区间，按原到期时间回填作品计划，旧缺口按 ID 暂存至首次处理，冲突进入 review。预留足够的空间和维护时间，核对模式、状态计数、待核对项和区间覆盖。未排空时脚本中止。隔离库核验通过后，用相同命令将 ROLLBACK 换成 COMMIT。完成切换的库拒绝旧入口重新注册。回退前停机，核对 Core 尚未确认的工作并恢复备份与配套服务，不要让两个入口同时运行。

## 参数与排期

```sh
go run ./cmd/rescratch-discovery -config config/rescratch-discovery.local.yaml \
  -checkpoints -once -rescan-interval 4320h -daily-growth 50,10,5
```

- `-once` 先尝试收件，再处理一次各组到期计划和一个区间窗口。常驻模式独立运行两个循环。`discovery.enabled=false` 只收结果。`-incremental-estimates` 与新模式互斥。
- `batch_size` 限制单次提交数，最高 2000。收件和确认每次最多 1000。区间排除已有计划，首轮完成后按区间号错峰复扫，后续周期默认 4320 小时。
- `-daily-growth` 按浏览、点赞、收藏顺序设置日增量阈值。示例值用于联调，默认 0,0,0 关闭快速增长判定。采样间隔 48 小时增加 100 次浏览，折合每天 50 次。首次公开或源码变化回到 1 天，快速增长缩短一档，已确认源码未变且三项增量全零才延长一档。档位为 1、3、7、15、30 天。缺测保持原档，技术失败或缺件一小时后再试。
- 变更摘要由 Core 透传。旧格式缺少 changes 时不会自行推断源码不变。没有全站排名依赖。

## 客户端协议

三种 POST 请求均使用站点 Bearer Token。下例省略 HTTP 头。独立复访将 admission 改成 independent，组和 mode 分别改用 scratch-refresh 和 refresh。

```text
POST /internal/v1/scheduler/tasks:batchSubmit
{"group":"scratch-discovery","admission":"prefix","task_type":"scratch.project.collect.v1","items":[{"work_key":"scratch/scan/1/1/101","payload":{"project_id":101,"mode":"discovery"},"eligible_at":"2026-12-31T10:00:00Z","expected_value":1}]}
{"group":"scratch-discovery","accepted_count":1,"items":[{"work_key":"scratch/scan/1/1/101","task_id":"t101","status":"accepted"}]}

POST /internal/v1/scheduler/results:pull
{"limit":1000}
{"items":[{"task_id":"t101","project_id":101,"mode":"discovery","work_key":"scratch/scan/1/1/101","status":"succeeded","finished_at":"2026-12-31T10:00:02Z","facts":{"version":1,"outcome":"saved","observed_at":"2026-12-31T10:00:01Z"}}]}

POST /internal/v1/scheduler/results:ack
{"task_ids":["t101"]}
{"items":[{"task_id":"t101","status":"acked"}]}
```

QUEUE_FULL 按 retry_after_ms 暂停对应组。IN_FLIGHT 等上一轮交接。INVALID_TASK 和 INPUT_CONFLICT 留存单项供核对。未知拒绝暂停窗口。网络超时保留原键，早到或身份冲突的结果不确认。已受理的独立任务长时间无结果时，空轮询期间用 GetTask 补查。ACK 允许 already_acked，未确认项留待重试。切换前需与 Core 核对重试有效期与清理窗口。
