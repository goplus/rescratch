package collect

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	syncapi "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

type discussionSource interface {
	Avatar(context.Context, upstream.RequestKey, int64, int) ([]byte, error)
	Comments(context.Context, upstream.RequestKey, string, int) ([]upstream.Comment, error)
}

type discussionArchive interface {
	SaveAuthor(context.Context, int64, archiveapi.Author) (archiveapi.AuthorResult, error)
	SaveCommenterAvatar(context.Context, int64, int64, []byte) error
	SaveCommentPage(context.Context, int64, archiveapi.CommentPage) (archiveapi.PageResult, error)
}

var _ discussionArchive = archiveapi.RepositoryClient{}

type authorLookup struct {
	done   chan struct{}
	status string
	retry  bool
}

type discussionBatch struct {
	mu      sync.Mutex
	authors map[int64]*authorLookup
}

func (b *discussionBatch) author(ctx context.Context, id int64, fetch func() string) string {
	for {
		if ctx.Err() != nil {
			return relatedError(ctx.Err(), "fetch_failed")
		}
		b.mu.Lock()
		entry, found := b.authors[id]
		if !found {
			entry = &authorLookup{done: make(chan struct{})}
			b.authors[id] = entry
		}
		b.mu.Unlock()
		if !found {
			// 只缓存处理结果，避免整轮持有所有评论者的图片字节。
			entry.status = fetch()
			b.mu.Lock()
			// 首个作品超时或触发站点暂停时，其他作品可重新下载头像。
			entry.retry = ctx.Err() != nil || entry.status == "paused"
			if entry.retry {
				delete(b.authors, id)
			}
			close(entry.done)
			b.mu.Unlock()
			return entry.status
		}
		select {
		case <-ctx.Done():
			return relatedError(ctx.Err(), "fetch_failed")
		case <-entry.done:
			if !entry.retry {
				return entry.status
			}
		}
	}
}

func (c discussionCollector) avatar(ctx context.Context, key upstream.RequestKey, id int64, size int, save func([]byte) error) string {
	return c.batch.author(ctx, id, func() string {
		data, err := c.source.Avatar(ctx, key, id, size)
		if err != nil {
			return relatedError(err, "fetch_failed")
		}
		if len(data) == 0 {
			return "invalid_response"
		}
		if err = save(data); err != nil {
			return relatedError(err, "save_failed")
		}
		return "fetched"
	})
}

type discussionCollector struct {
	source  discussionSource
	archive discussionArchive
	batch   *discussionBatch
	budget  time.Duration
}

func isPublicMetadata(meta *archiveapi.Metadata) bool {
	return meta != nil && meta.Public != nil && *meta.Public
}

func (c discussionCollector) collect(ctx context.Context, key upstream.RequestKey, meta *archiveapi.Metadata) syncapi.RelatedCollectionReport {
	if c.budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.budget)
		defer cancel()
	}
	report := syncapi.RelatedCollectionReport{
		Author: syncapi.AuthorCollectionReport{Avatar: "not_attempted", Save: "not_attempted"},
	}
	var username string
	if meta.Author.Username != nil {
		username = *meta.Author.Username
	}
	if id := meta.Author.ID; id != nil && *id > 0 && strings.TrimSpace(username) != "" {
		author := archiveapi.Author{UserID: *id, Username: username}
		result, err := c.archive.SaveAuthor(ctx, key.Project, author)
		report.Author = syncapi.AuthorCollectionReport{UserID: *id, Save: "saved", Avatar: "not_attempted"}
		switch {
		case err != nil:
			report.Author.Save = relatedError(err, "save_failed")
		case !result.MissingAvatar:
			report.Author.Avatar = "reused"
		case !meta.Author.AvatarAvailable:
			report.Author.Avatar = "unavailable"
		default:
			report.Author.Avatar = c.avatar(ctx, key, *id, 90, func(data []byte) error {
				author.Avatar = data
				_, err := c.archive.SaveAuthor(ctx, key.Project, author)
				return err
			})
		}
	}
	if strings.TrimSpace(username) == "" {
		report.Comments.Failures = append(report.Comments.Failures, syncapi.CommentCollectionFailure{Stage: "roots_fetch", Reason: "owner_missing"})
		return report
	}

	// 优先提交两页正文，慢头像不应挤占第二页的请求预算。
	missing := make(map[int64]bool)
	report.Comments.Complete = c.pages(ctx, key, username, &report.Comments, missing)
	for uid, valid := range missing {
		if !valid || c.avatar(ctx, key, uid, 60, func(data []byte) error { return c.archive.SaveCommenterAvatar(ctx, key.Project, uid, data) }) != "fetched" {
			report.Comments.AvatarFailures++
		}
	}
	return report
}

func (c discussionCollector) pages(ctx context.Context, key upstream.RequestKey, username string, report *syncapi.CommentCollectionReport, missing map[int64]bool) bool {
	fail := func(stage, reason string) {
		report.Failures = append(report.Failures, syncapi.CommentCollectionFailure{Stage: stage, Reason: reason})
	}
	for _, offset := range []int{0, upstream.CommentPageSize} {
		page, err := c.source.Comments(ctx, key, username, offset)
		if err != nil {
			fail("roots_fetch", relatedError(err, "fetch_failed"))
			return false
		}
		if len(page) == 0 {
			break
		}
		counts := &report.Roots
		counts.Read += len(page)
		items := make([]archiveapi.Comment, len(page))
		candidates := make(map[int64]bool, len(page))
		for i, item := range page {
			items[i] = item.Comment
			if item.UserID > 0 {
				candidates[item.UserID] = candidates[item.UserID] || item.AvatarAvailable
			}
		}
		result, err := c.archive.SaveCommentPage(ctx, key.Project, archiveapi.CommentPage{Items: items})
		if err != nil {
			fail("roots_save", relatedError(err, "save_failed"))
			return false
		}
		if result.Added < 0 || result.Duplicate < 0 || result.Skipped < 0 || result.Added+result.Duplicate+result.Skipped != len(items) {
			fail("roots_save", "invalid_page_result")
			return false
		}
		counts.Added += result.Added
		counts.Duplicate += result.Duplicate
		counts.Skipped += result.Skipped
		if result.Skipped > 0 {
			fail("roots_save", "records_skipped")
		}
		for _, uid := range result.MissingAvatarUserIDs {
			if valid, ok := candidates[uid]; ok {
				missing[uid] = missing[uid] || valid
			}
		}
		// 按原始页长判断，不因隐藏、重复或无效记录补抓。
		if len(page) < upstream.CommentPageSize {
			break
		}
	}
	return len(report.Failures) == 0
}

func relatedError(err error, fallback string) string {
	var pause *upstream.RetryAfterError
	switch {
	case errors.As(err, &pause):
		return "paused"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	}
	var failure *upstream.Failure
	if errors.As(err, &failure) {
		switch failure.Code {
		case "INVALID_METADATA", "INVALID_THUMBNAIL":
			return "invalid_response"
		case "UPSTREAM_NETWORK_ERROR":
			return "connection_error"
		case "UPSTREAM_RESPONSE_TOO_LARGE":
			return "response_too_large"
		}
		if status, found := strings.CutPrefix(failure.Code, "UPSTREAM_HTTP_"); found {
			if code, err := strconv.Atoi(status); err == nil && code >= 100 && code <= 599 {
				return "http_" + strconv.Itoa(code)
			}
		}
	}
	return fallback
}

type discussionKey struct{}

func withDiscussionSource(ctx context.Context, source upstream.Scratch) context.Context {
	c, ok := ctx.Value(discussionKey{}).(discussionCollector)
	if !ok {
		return ctx
	}
	c.source = source
	return context.WithValue(ctx, discussionKey{}, c)
}
