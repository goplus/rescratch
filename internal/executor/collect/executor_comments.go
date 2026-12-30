package collect

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"math"
	"strconv"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// 游标绑定作品和旧页边界，发现侧只保存并原样回传。
func cursorPrefix(p handler.CommentsPagePayload) string {
	var stop d.CommentID
	if p.StopAtCommentID != nil {
		stop = *p.StopAtCommentID
	}
	return fmt.Sprintf("roots/%d/%d/", p.ProjectID, stop)
}
func pageOffset(p handler.CommentsPagePayload) (int, error) {
	if p.Cursor == nil {
		return 0, nil
	}
	value, ok := strings.CutPrefix(string(*p.Cursor), cursorPrefix(p))
	n, err := strconv.Atoi(value)
	if !ok || err != nil || n <= 0 || n > math.MaxInt-scratch.CommentPageSize || n%scratch.CommentPageSize != 0 || value != strconv.Itoa(n) {
		return 0, failure("INVALID_COMMENT_CURSOR")
	}
	return n, nil
}

type commentInput struct {
	Page     d.CommentPage   // 抓取时确定的边界和观察时间
	Comments api.CommentPage // 仅保留已过滤的本页公开评论
}

func (x *execution) comments(ctx context.Context, p handler.CommentsPagePayload, offset int) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: p.ProjectID}
	if x.w.discussionArchive == nil {
		return out, failure("COMMENTS_UNAVAILABLE")
	}
	var raw []byte
	err := x.w.pg.DB.QueryRowContext(ctx, `SELECT stage_input FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, x.source, p.ProjectID).Scan(&raw)
	if err != nil {
		return out, err
	}
	var input commentInput
	if len(raw) > 0 {
		if json.Unmarshal(raw, &input) != nil || input.Comments.OperationID != x.commentOperation() {
			return out, failure("INVALID_SAVED_PAGE")
		}
	} else {
		input, err = x.fetchPage(ctx, p, offset)
		if err != nil {
			return out, err
		}
		if err = x.stage(ctx, p.ProjectID, input); err != nil {
			return out, err
		}
	}
	counts, err := x.w.discussionArchive.SaveCommentPage(ctx, int64(p.ProjectID), input.Comments)
	if err != nil {
		return out, err
	}
	if counts.Added < 0 || counts.Duplicate < 0 || counts.Skipped < 0 || counts.Added+counts.Duplicate+counts.Skipped != len(input.Comments.Items) {
		return out, failure("INVALID_COMMENT_RECEIPT")
	}
	page := input.Page
	page.Added, page.Duplicate, page.Skipped = d.Count(counts.Added), d.Count(counts.Duplicate), d.Count(counts.Skipped)
	out.Comments = &page
	out.Receipt = new(d.ReceiptRef("comments/" + input.Comments.OperationID))
	return out, nil
}

func (x *execution) fetchPage(ctx context.Context, p handler.CommentsPagePayload, offset int) (commentInput, error) {
	key := scratch.RequestKey{Run: x.run, Project: int64(p.ProjectID)}
	client := x.w.collector.Scratch
	meta, _, err := client.Metadata(ctx, key)
	if err != nil {
		return commentInput{}, err
	}
	var snapshot scratch.MetadataSnapshot
	if meta == nil || json.Unmarshal(meta.Snapshot, &snapshot) != nil || snapshot.Author.Username == nil {
		return commentInput{}, failure("COMMENT_AUTHOR_UNAVAILABLE")
	}
	items, err := client.CommentPage(ctx, key, *snapshot.Author.Username, offset)
	if err != nil {
		return commentInput{}, err
	}
	page := d.CommentPage{SampledAt: time.Now().UTC(), Stop: "end", Finished: true}
	if len(items) == scratch.CommentPageSize {
		page.Finished = false
		page.Stop = "more"
		page.Next = new(d.Cursor(cursorPrefix(p) + strconv.Itoa(offset+scratch.CommentPageSize)))
	}
	for i, c := range items {
		if c.CommentID <= 0 {
			continue
		}
		if offset == 0 && page.Head == nil {
			page.Head = new(d.CommentID(c.CommentID))
		}
		if p.StopAtCommentID != nil && c.CommentID == int64(*p.StopAtCommentID) {
			// 打到上次边界时包含边界项，归档去重后保留准确的首页头部与读取数。
			items = items[:i+1]
			page.Next, page.Finished, page.Stop = nil, true, "boundary"
			break
		}
	}
	page.Read = d.Count(len(items))
	return commentInput{Page: page, Comments: api.CommentPage{OperationID: x.commentOperation(), Items: items}}, nil
}

func (x *execution) commentOperation() string {
	if x.member == "" {
		return x.source.String()
	}
	return uuid.NewSHA1(x.source, []byte(x.member)).String()
}
