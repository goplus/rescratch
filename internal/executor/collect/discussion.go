package collect

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	executorapi "github.com/goplus/rescratch/api/executor"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

type discussionSource interface {
	Avatar(context.Context, scratch.RequestKey, int64) ([]byte, error)
	Comments(context.Context, scratch.RequestKey, string, int) ([]archiveapi.Comment, error)
}

type discussionArchive interface {
	SaveAuthor(context.Context, int64, archiveapi.Author) (archiveapi.AuthorResult, error)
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
			// 只缓存处理结果，避免整轮持有作者头像字节。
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

func (c discussionCollector) avatar(ctx context.Context, key scratch.RequestKey, id int64, save func([]byte) error) string {
	return c.batch.author(ctx, id, func() string {
		data, err := c.source.Avatar(ctx, key, id)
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

func (c discussionCollector) collect(ctx context.Context, key scratch.RequestKey, meta *archiveapi.Metadata) executorapi.RelatedCollectionReport {
	if c.budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.budget)
		defer cancel()
	}
	report := executorapi.RelatedCollectionReport{
		Author: executorapi.AuthorCollectionReport{Avatar: "not_attempted", Save: "not_attempted"},
	}
	var username string
	if meta.Author.Username != nil {
		username = *meta.Author.Username
	}
	if id := meta.Author.ID; id != nil && *id > 0 && strings.TrimSpace(username) != "" {
		author := archiveapi.Author{UserID: *id, Username: username}
		result, err := c.archive.SaveAuthor(ctx, key.Project, author)
		report.Author = executorapi.AuthorCollectionReport{UserID: *id, Save: "saved", Avatar: "not_attempted"}
		switch {
		case err != nil:
			report.Author.Save = relatedError(err, "save_failed")
		case !result.MissingAvatar:
			report.Author.Avatar = "reused"
		case !meta.Author.AvatarAvailable:
			report.Author.Avatar = "unavailable"
		default:
			report.Author.Avatar = c.avatar(ctx, key, *id, func(data []byte) error {
				author.Avatar = data
				_, err := c.archive.SaveAuthor(ctx, key.Project, author)
				return err
			})
		}
	}
	if strings.TrimSpace(username) == "" {
		report.Comments.Failures = append(report.Comments.Failures, executorapi.CommentCollectionFailure{Stage: "roots_fetch", Reason: "owner_missing"})
		return report
	}
	report.Comments.Complete = c.pages(ctx, key, username, &report.Comments)
	return report
}

func (c discussionCollector) pages(ctx context.Context, key scratch.RequestKey, username string, report *executorapi.CommentCollectionReport) bool {
	fail := func(stage, reason string) {
		report.Failures = append(report.Failures, executorapi.CommentCollectionFailure{Stage: stage, Reason: reason})
	}
	for _, offset := range []int{0, scratch.CommentPageSize} {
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
		result, err := c.archive.SaveCommentPage(ctx, key.Project, archiveapi.CommentPage{Items: page})
		if err != nil {
			fail("roots_save", relatedError(err, "save_failed"))
			return false
		}
		if result.Added < 0 || result.Duplicate < 0 || result.Skipped < 0 || result.Added+result.Duplicate+result.Skipped != len(page) {
			fail("roots_save", "invalid_page_result")
			return false
		}
		counts.Added += result.Added
		counts.Duplicate += result.Duplicate
		counts.Skipped += result.Skipped
		if result.Skipped > 0 {
			fail("roots_save", "records_skipped")
		}
		// 按原始页长判断，不因隐藏、重复或无效记录补抓。
		if len(page) < scratch.CommentPageSize {
			break
		}
	}
	return len(report.Failures) == 0
}

func relatedError(err error, fallback string) string {
	var pause *scratch.RetryAfterError
	switch {
	case errors.As(err, &pause):
		return "paused"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	}
	var failure *scratch.Failure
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

func withDiscussionSource(ctx context.Context, source scratch.Client) context.Context {
	c, ok := ctx.Value(discussionKey{}).(discussionCollector)
	if !ok {
		return ctx
	}
	c.source = source
	return context.WithValue(ctx, discussionKey{}, c)
}
