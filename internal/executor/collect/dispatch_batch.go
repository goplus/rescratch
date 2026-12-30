package collect

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
)

// 逐项持久化，重启仅复用同一输入的已完成项。
func (w *Worker) executeBatch(ctx context.Context, kind api.TaskType, items []d.BatchItem, p executor.Progress) (executor.Result, error) {
	run, err := uuid.Parse(p.DispatchID)
	if err != nil || p.Save == nil {
		return executor.Result{}, executor.ErrInvalidDispatch
	}
	return w.runItems(ctx, p, kind, nil, func(ctx context.Context, x *execution) error {
		if _, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_runs SET configured_project_count=$2 WHERE dispatch_id=$1`, run, len(items)); err != nil {
			return err
		}
		rows, err := w.pg.DB.QueryContext(ctx, `SELECT position,member_key FROM sync.dispatch_item_results WHERE run_id=$1`, x.source)
		if err != nil {
			return err
		}
		defer rows.Close()
		saved := make(map[int]bool)
		for rows.Next() {
			var pos int
			var key string
			if err = rows.Scan(&pos, &key); err != nil {
				return err
			}
			if pos < 1 || pos > len(items) || items[pos-1].Key != key {
				return executor.ErrInvalidResult
			}
			saved[pos] = true
		}
		if err = rows.Err(); err != nil {
			return err
		}
		// 发布或保存首项时也可能丢失响应，先保存恢复源。
		if p.Previous.Checkpoint == nil {
			if err = x.save(ctx); err != nil {
				return err
			}
		}
		var pending error
		gaps := map[int]d.ItemResult{}
		var mu sync.Mutex
		err = runMembers(ctx, kind, len(items), func(ctx context.Context, i int) error {
			item := items[i]
			if !saved[i+1] {
				// 每项独立计量，避免同时运行的评论页重复计费。
				child := &execution{w: w, run: x.run, source: x.source, kind: kind, progress: p, member: item.Key}
				result, err := child.executeMember(context.WithValue(ctx, meterKey{}, &child.meter), item)
				x.meter.requests.Add(child.meter.requests.Load())
				x.meter.download.Add(child.meter.download.Load())
				x.meter.upload.Add(child.meter.upload.Load())
				x.meter.workers.Add(child.meter.workers.Load())
				if err != nil {
					var retry *executor.Failure
					if errors.As(err, &retry) && retry.Code == "PUBLICATION_PENDING" {
						mu.Lock()
						pending = err
						result.ErrorCode = retry.Code
						gaps[i+1] = result
						mu.Unlock()
						return nil
					}
					return err
				}
				raw, err := json.Marshal(result)
				if err != nil {
					return err
				}
				if _, err = w.pg.DB.ExecContext(ctx, `INSERT INTO sync.dispatch_item_results(run_id,position,member_key,detail) VALUES($1,$2,$3,$4)`, x.source, i+1, item.Key, string(raw)); err != nil {
					return err
				}
			}
			mu.Lock()
			defer mu.Unlock()
			x.done++
			if x.done == 1 || x.done%16 == 0 || x.done == len(items) || time.Since(x.started) > time.Minute && x.done%4 == 0 {
				return x.save(ctx)
			}
			return nil
		}, &x.meter)
		if err != nil {
			return err
		}
		if pending != nil {
			// 冻结本次缺口。已落库成员不可变，后续尝试成功也不能修改旧引用返回的结果。
			raw, err := json.Marshal(gaps)
			if err != nil {
				return err
			}
			if _, err = w.pg.DB.ExecContext(ctx, `INSERT INTO sync.dispatch_pending_results(run_id,source_id,gaps) VALUES($1,$2,$3)
             ON CONFLICT(run_id) DO UPDATE SET gaps=excluded.gaps`, run, x.source, string(raw)); err != nil {
				return err
			}
			x.partial = true
		}
		return pending
	}, run, true)
}

func (x *execution) executeMember(ctx context.Context, b d.BatchItem) (d.ItemResult, error) {
	out := d.ItemResult{Key: b.Key}
	itemCtx := ctx
	if x.w.ProjectBudget > 0 {
		var cancel context.CancelFunc
		itemCtx, cancel = withBudget(ctx, x.w.collector.projectDeadline())
		defer cancel()
	}
	var collect func() (d.CollectionResult, error)
	switch {
	case b.Archive != nil:
		out.ProjectID = b.Archive.ProjectID
		collect = func() (d.CollectionResult, error) {
			start := time.Now()
			timing := new(archiveTiming)
			result, err := x.archive(context.WithValue(itemCtx, archiveTimingKey{}, timing), handler.ProjectArchivePayload(*b.Archive))
			x.w.archiveStats.record(start, timing, err != nil)
			return result, err
		}
	case b.Comments != nil:
		p := handler.CommentsPagePayload(*b.Comments)
		out.ProjectID = p.ProjectID
		collect = func() (d.CollectionResult, error) {
			offset, err := pageOffset(p)
			if err != nil {
				return d.CollectionResult{}, err
			}
			return x.comments(itemCtx, p, offset)
		}
	case b.Asset != nil && b.Asset.Project != nil:
		p := handler.AssetRepairPayload(*b.Asset.Project)
		out.ProjectID = p.ProjectID
		collect = func() (d.CollectionResult, error) { return x.repair(itemCtx, p) }
	case b.Asset != nil && b.Asset.Avatar != nil:
		out.ProjectID = b.Asset.Avatar.ProjectID
		collect = func() (d.CollectionResult, error) { return x.avatar(itemCtx, *b.Asset.Avatar) }
	default:
		return out, executor.ErrInvalidDispatch
	}
	// 归档与评论按作品保存执行结果。素材可有多个同作品成员。
	if b.Asset == nil {
		saved, _, err := x.beginItem(ctx, out.ProjectID, b.Key)
		if err != nil {
			return out, err
		}
		if saved {
			var raw []byte
			if err = x.w.pg.DB.QueryRowContext(ctx, `SELECT result_detail,coalesce(result_detail->>'ErrorCode','') FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, x.source, out.ProjectID).Scan(&raw, &out.ErrorCode); err != nil {
				return out, err
			}
			if out.ErrorCode != "" {
				return out, nil
			}
			err = json.Unmarshal(raw, &out.Result)
			return out, err
		}
	}
	measured := x.measureItem()
	result, err := collect()
	out.Usage = measured()
	if ctx.Err() != nil {
		return out, ctx.Err()
	}
	if err != nil {
		var f *executor.Failure
		if errors.As(classifyExecution(err), &f) {
			out.ErrorCode = f.Code
		} else {
			out.ErrorCode = "COLLECTION_UNAVAILABLE"
		}
		if b.Archive != nil && errors.Is(err, context.DeadlineExceeded) {
			return out, err
		}
		if out.ErrorCode == "UPSTREAM_PAUSED" || b.Archive != nil && errors.Is(err, archiveapi.ErrUnavailable) {
			return out, err
		}
		if b.Asset == nil {
			if b.Archive != nil {
				return out, x.finishItem(ctx, out.ProjectID, "failed", d.OutcomeUnknown, nil, out)
			}
			// 已冻结评论页时续跑原单，不能换身份重采。
			var pending bool
			if checkErr := x.w.pg.DB.QueryRowContext(ctx, `SELECT stage_input IS NOT NULL FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, x.source, out.ProjectID).Scan(&pending); checkErr != nil {
				return out, checkErr
			}
			if pending && (f != nil && f.RetryAt != nil || errors.Is(err, context.DeadlineExceeded)) {
				return out, retry("PUBLICATION_PENDING")
			}
			return out, x.finishItem(ctx, out.ProjectID, "failed", d.OutcomeUnknown, nil, out)
		}
		return out, nil
	}
	if result.ProjectID != out.ProjectID {
		return out, executor.ErrInvalidResult
	}
	out.Result = &result
	if b.Asset == nil {
		err = x.finishItem(ctx, out.ProjectID, "complete", d.OutcomeSaved, result.Receipt, result)
	}
	return out, err
}

func (w *Worker) batchPage(ctx context.Context, page d.ResultPage, source string, after int64, limit int, partial bool) (d.ResultPage, error) {
	query := `SELECT position,detail FROM sync.dispatch_item_results WHERE run_id=$1 AND position>$2 ORDER BY position LIMIT $3`
	if partial {
		query = `WITH snapshot AS (SELECT source_id,gaps FROM sync.dispatch_pending_results WHERE run_id=$1)
        SELECT position,detail FROM sync.dispatch_item_results r JOIN snapshot s ON r.run_id=s.source_id
        WHERE position>$2 AND NOT (s.gaps ? position::text)
        UNION ALL SELECT key::int AS position,value FROM snapshot,LATERAL jsonb_each(gaps) WHERE key::int>$2
        ORDER BY position LIMIT $3`
	}
	rows, err := w.pg.DB.QueryContext(ctx, query, source, after, limit+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var pos int64
		var raw []byte
		if err = rows.Scan(&pos, &raw); err != nil {
			return page, err
		}
		if pos != after+int64(len(page.Results))+1 {
			return page, executor.ErrInvalidResult
		}
		if len(page.Results) == limit {
			page.NextCursor = new(d.Cursor(strconv.FormatInt(pos-1, 10)))
			break
		}
		var r d.ItemResult
		if json.Unmarshal(raw, &r) != nil || r.Key == "" || r.ProjectID <= 0 || (r.Result == nil) == (r.ErrorCode == "") {
			return page, executor.ErrInvalidResult
		}
		page.Results = append(page.Results, r)
	}
	if err = rows.Err(); err != nil {
		return page, err
	}
	if len(page.Results) == 0 {
		return page, executor.ErrInvalidResult
	}
	return page, nil
}

// 评论批内作品互异。原派发位与借用位分别归还，任一页结束即可补位。
func runMembers(ctx context.Context, kind api.TaskType, n int, run func(context.Context, int) error, m *meter) error {
	if kind != api.CommentsPage || n < 2 {
		for i := range n {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := run(ctx, i); err != nil {
				return err
			}
		}
		return nil
	}
	const limit = 8
	child, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	finished := make(chan bool, limit)
	launch := func(pos int, release func()) {
		defer func() {
			if recover() != nil {
				cancel(executor.ErrInvalidResult)
			}
			finished <- release == nil
		}()
		if release != nil {
			defer release()
			start := time.Now()
			defer func() { m.workers.Add(int64(time.Since(start))) }()
		}
		if err := run(child, pos); err != nil {
			cancel(err)
		}
	}
	baseFree := true
	next, active := 0, 0
	for {
		for next < n && active < limit && child.Err() == nil {
			var release func()
			if baseFree {
				baseFree = false
			} else {
				var ok bool
				release, ok = executor.BorrowWorker(child)
				if !ok {
					break
				}
			}
			go launch(next, release)
			next++
			active++
		}
		if active == 0 {
			return context.Cause(child)
		}
		if <-finished {
			baseFree = true
		}
		active--
	}
}
