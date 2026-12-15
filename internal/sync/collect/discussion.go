package collect

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	syncapi "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

type discussionSource interface {
	Profile(context.Context, upstream.RequestKey, int64, string) (upstream.Profile, error)
	Avatar(context.Context, upstream.RequestKey, string) ([]byte, error)
	Comments(context.Context, upstream.RequestKey, string, int64, int) ([]upstream.Comment, error)
}

type discussionArchive interface {
	SaveAuthor(context.Context, int64, archiveapi.Author) error
	SaveCommentPage(context.Context, int64, archiveapi.CommentPage) (archiveapi.PageResult, error)
}

var _ discussionArchive = archiveapi.RepositoryClient{}

type authorData struct {
	bio            *string
	avatar         []byte
	profile, image string
}

type authorLookup struct {
	done  chan struct{}
	data  authorData
	retry bool
}

type discussionBatch struct {
	mu      sync.Mutex
	authors map[int64]*authorLookup
}

func (b *discussionBatch) author(ctx context.Context, source discussionSource, key upstream.RequestKey, id int64, username string) authorData {
	for {
		if ctx.Err() != nil {
			return authorData{profile: relatedError(ctx.Err(), "fetch_failed"), image: "not_attempted"}
		}
		b.mu.Lock()
		entry, found := b.authors[id]
		if !found {
			entry = &authorLookup{done: make(chan struct{})}
			b.authors[id] = entry
		}
		b.mu.Unlock()
		if !found {
			entry.data = fetchAuthor(ctx, source, key, id, username)
			b.mu.Lock()
			// 首个作品超时或触发站点暂停时，其他作品可重新获取资料。
			entry.retry = ctx.Err() != nil || entry.data.profile == "paused" || entry.data.image == "paused"
			if entry.retry {
				delete(b.authors, id)
			}
			close(entry.done)
			b.mu.Unlock()
			return entry.data
		}
		select {
		case <-ctx.Done():
			return authorData{profile: relatedError(ctx.Err(), "fetch_failed"), image: "not_attempted"}
		case <-entry.done:
			if !entry.retry {
				return entry.data
			}
		}
	}
}

func fetchAuthor(ctx context.Context, source discussionSource, key upstream.RequestKey, id int64, username string) authorData {
	data := authorData{image: "not_attempted"}
	profile, err := source.Profile(ctx, key, id, username)
	if err != nil {
		data.profile = relatedError(err, "fetch_failed")
		return data
	}
	data.bio, data.profile, data.image = profile.Bio, "fetched", "unavailable"
	if profile.AvatarURL != "" {
		data.avatar, err = source.Avatar(ctx, key, profile.AvatarURL)
		switch {
		case err != nil:
			data.avatar = nil
			data.image = relatedError(err, "fetch_failed")
		case len(data.avatar) == 0:
			data.image = "invalid_response"
		default:
			data.image = "fetched"
		}
	}
	return data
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
		Author: syncapi.AuthorCollectionReport{Profile: "identity_missing", Avatar: "not_attempted", Save: "not_attempted"},
	}
	var username string
	if meta.Author.Username != nil {
		username = *meta.Author.Username
	}
	if id := meta.Author.ID; id != nil && *id > 0 && strings.TrimSpace(username) != "" {
		data := c.batch.author(ctx, c.source, key, *id, username)
		report.Author = syncapi.AuthorCollectionReport{UserID: *id, Profile: data.profile, Avatar: data.image, Save: "saved"}
		author := archiveapi.Author{UserID: *id, Username: username, Bio: data.bio, Avatar: data.avatar}
		err := c.archive.SaveAuthor(ctx, key.Project, author)
		if err != nil && len(author.Avatar) > 0 && ctx.Err() == nil {
			report.Author.Avatar = relatedError(err, "save_failed")
			author.Avatar = nil
			err = c.archive.SaveAuthor(ctx, key.Project, author)
		}
		if err != nil {
			report.Author.Save = relatedError(err, "save_failed")
		}
	}
	if strings.TrimSpace(username) == "" {
		report.Comments.Failures = append(report.Comments.Failures, syncapi.CommentCollectionFailure{Stage: "roots_fetch", Reason: "owner_missing"})
		return report
	}

	report.Comments.Complete = c.pages(ctx, key, username, 0, &report.Comments)
	return report
}

func (c discussionCollector) pages(ctx context.Context, key upstream.RequestKey, username string, parent int64, report *syncapi.CommentCollectionReport) bool {
	counts, stage := &report.Roots, "roots"
	if parent != 0 {
		counts, stage = &report.Replies, "replies"
	}
	fail := func(operation, reason string) {
		report.Failures = append(report.Failures, syncapi.CommentCollectionFailure{Stage: stage + "_" + operation, Reason: reason, ParentID: parent})
	}
	complete := true
	// 重跑时整页都可能已入库，用本轮页内 ID 判断上游是否重复返回同一页。
	seen := make(map[[sha256.Size]byte]struct{})
	emptyIDs := 0
	for offset := 0; ; {
		if err := ctx.Err(); err != nil {
			fail("fetch", relatedError(err, "fetch_failed"))
			return false
		}
		page, err := c.source.Comments(ctx, key, username, parent, offset)
		if err != nil {
			fail("fetch", relatedError(err, "fetch_failed"))
			return false
		}
		if len(page) == 0 {
			return complete
		}
		counts.Read += len(page)
		items := make([]archiveapi.Comment, len(page))
		ids := make([]int64, 0, len(page))
		for i, item := range page {
			items[i] = item.Comment
			if item.CommentID > 0 {
				ids = append(ids, item.CommentID)
			}
		}
		if len(ids) == 0 {
			emptyIDs++
		} else {
			emptyIDs = 0
			slices.Sort(ids)
			buf := make([]byte, 0, len(ids)*8)
			for _, id := range ids {
				buf = binary.LittleEndian.AppendUint64(buf, uint64(id))
			}
			digest := sha256.Sum256(buf)
			if _, repeated := seen[digest]; repeated {
				fail("pagination", "repeated_page")
				return false
			}
			seen[digest] = struct{}{}
		}

		result, err := c.archive.SaveCommentPage(ctx, key.Project, archiveapi.CommentPage{ParentID: parent, Items: items})
		if err != nil {
			fail("save", relatedError(err, "save_failed"))
			return false
		}
		if result.Added < 0 || result.Duplicate < 0 || result.Skipped < 0 || result.Added+result.Duplicate+result.Skipped != len(items) {
			fail("save", "invalid_page_result")
			return false
		}
		counts.Added += result.Added
		counts.Duplicate += result.Duplicate
		counts.Skipped += result.Skipped
		if result.Skipped != 0 {
			fail("save", "records_skipped")
			complete = false
		}
		if emptyIDs == 2 {
			fail("pagination", "no_progress")
			return false
		}
		if parent == 0 {
			for _, root := range page {
				if ctx.Err() != nil {
					break
				}
				if root.CommentID <= 0 || (root.ReplyCount != nil && *root.ReplyCount == 0) ||
					(result.Skipped > 0 && (root.UserID <= 0 || root.CreatedAt.IsZero() || strings.TrimSpace(root.Username) == "" || strings.TrimSpace(root.Content) == "")) {
					continue
				}
				if !c.pages(ctx, key, username, root.CommentID, report) {
					complete = false
				}
			}
		}
		offset += len(page)
	}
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
