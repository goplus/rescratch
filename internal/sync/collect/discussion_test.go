package collect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	syncapi "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

type discussionFixture struct {
	profile    func(context.Context) (upstream.Profile, error)
	avatar     func() ([]byte, error)
	comments   func(parent int64, offset int) ([]upstream.Comment, error)
	saveAuthor func(archiveapi.Author) error
	savePage   func(archiveapi.CommentPage) (archiveapi.PageResult, error)
}

func (f discussionFixture) Profile(ctx context.Context, _ upstream.RequestKey, _ int64, _ string) (upstream.Profile, error) {
	return f.profile(ctx)
}

func (f discussionFixture) Avatar(context.Context, upstream.RequestKey, string) ([]byte, error) {
	return f.avatar()
}

func (f discussionFixture) Comments(_ context.Context, _ upstream.RequestKey, _ string, parent int64, offset int) ([]upstream.Comment, error) {
	return f.comments(parent, offset)
}

func (f discussionFixture) SaveAuthor(_ context.Context, _ int64, a archiveapi.Author) error {
	return f.saveAuthor(a)
}

func (f discussionFixture) SaveCommentPage(_ context.Context, _ int64, p archiveapi.CommentPage) (archiveapi.PageResult, error) {
	return f.savePage(p)
}

func TestDiscussionSavesPagesInOrderAndContinuesAfterReplyFailure(t *testing.T) {
	var calls []string
	record := func(id, parent, target int64, replies *int) upstream.Comment {
		return upstream.Comment{Comment: archiveapi.Comment{
			CommentID: id, ParentID: parent, ReplyToUserID: target,
			UserID: 21, Username: "reader", Content: "discussion", CreatedAt: time.Now(),
		}, ReplyCount: replies}
	}
	root := []upstream.Comment{record(501, 0, 0, new(0)), record(502, 0, 0, nil), record(503, 0, 0, new(1))}
	f := discussionFixture{
		comments: func(parent int64, offset int) ([]upstream.Comment, error) {
			calls = append(calls, fmt.Sprintf("fetch %d:%d", parent, offset))
			switch {
			case parent == 0 && offset == 0:
				return root, nil
			case parent == 0 && offset == 3:
				return []upstream.Comment{record(505, 0, 0, new(0)), {}}, nil
			case parent == 502:
				return nil, errors.New("private upstream detail")
			case parent == 503 && offset == 0:
				return []upstream.Comment{record(504, 503, 21, nil)}, nil
			default:
				return nil, nil
			}
		},
		savePage: func(p archiveapi.CommentPage) (archiveapi.PageResult, error) {
			calls = append(calls, fmt.Sprintf("save %d:%d", p.ParentID, len(p.Items)))
			if p.ParentID != 0 && (p.Items[0].ParentID != 503 || p.Items[0].ReplyToUserID != 21) {
				t.Fatalf("reply relationships were lost: %+v", p.Items[0])
			}
			if p.ParentID == 0 && len(p.Items) == 2 {
				return archiveapi.PageResult{Duplicate: 1, Skipped: 1}, nil
			}
			return archiveapi.PageResult{Added: len(p.Items)}, nil
		},
	}
	meta := new(archiveapi.Metadata)
	meta.Author.Username = new("owner")
	report := (discussionCollector{source: f, archive: f}).collect(t.Context(), upstream.RequestKey{Project: 100}, meta)
	want := []string{"fetch 0:0", "save 0:3", "fetch 502:0", "fetch 503:0", "save 503:1", "fetch 503:1", "fetch 0:3", "save 0:2", "fetch 0:5"}
	if !slices.Equal(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	comments := report.Comments
	if comments.Complete || comments.Roots != (syncapi.CommentPageCounts{Read: 5, Added: 3, Duplicate: 1, Skipped: 1}) ||
		comments.Replies != (syncapi.CommentPageCounts{Read: 1, Added: 1}) ||
		!slices.Equal(comments.Failures, []syncapi.CommentCollectionFailure{
			{Stage: "replies_fetch", Reason: "fetch_failed", ParentID: 502},
			{Stage: "roots_save", Reason: "records_skipped"},
		}) {
		t.Fatalf("report = %+v", report)
	}
}

func TestDiscussionStopsOnRepeatedPageOrFailedWrite(t *testing.T) {
	for _, failWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("write fails=%t", failWrite), func(t *testing.T) {
			var offsets []int
			f := discussionFixture{
				comments: func(_ int64, offset int) ([]upstream.Comment, error) {
					offsets = append(offsets, offset)
					if len(offsets) > 3 {
						t.Fatal("pagination kept requesting the same page")
					}
					id := int64(20)
					if offset != 0 && failWrite {
						id++
					}
					return []upstream.Comment{{Comment: archiveapi.Comment{CommentID: id}, ReplyCount: new(0)}}, nil
				},
				savePage: func(page archiveapi.CommentPage) (archiveapi.PageResult, error) {
					if page.Items[0].CommentID == 21 {
						return archiveapi.PageResult{}, errors.New("page transaction rolled back")
					}
					return archiveapi.PageResult{Added: 1}, nil
				},
			}
			var report syncapi.CommentCollectionReport
			complete := (discussionCollector{source: f, archive: f}).pages(t.Context(), upstream.RequestKey{}, "owner", 0, &report)
			reason := "repeated_page"
			if failWrite {
				reason = "save_failed"
			}
			if complete || !slices.Equal(offsets, []int{0, 1}) || report.Roots.Read != 2 || report.Roots.Added != 1 ||
				len(report.Failures) != 1 || report.Failures[0].Reason != reason {
				t.Fatalf("complete=%t offsets=%v report=%+v", complete, offsets, report)
			}
		})
	}
}

func TestDiscussionDeduplicatesAuthorAndKeepsBioAfterAvatarFailure(t *testing.T) {
	var profiles, avatars, saved atomic.Int32
	begin, release := make(chan struct{}), make(chan struct{})
	f := discussionFixture{
		profile: func(ctx context.Context) (upstream.Profile, error) {
			if profiles.Add(1) == 1 {
				close(begin)
			}
			select {
			case <-release:
				return upstream.Profile{Bio: new(""), AvatarURL: "https://avatar.invalid"}, nil
			case <-ctx.Done():
				return upstream.Profile{}, ctx.Err()
			}
		},
		avatar: func() ([]byte, error) {
			avatars.Add(1)
			return nil, errors.New("avatar unavailable")
		},
		saveAuthor: func(a archiveapi.Author) error {
			if a.UserID == 22 && a.Username == "owner" && a.Bio != nil && *a.Bio == "" && a.Avatar == nil {
				saved.Add(1)
			}
			return nil
		},
		comments: func(int64, int) ([]upstream.Comment, error) { return nil, nil },
	}
	meta := new(archiveapi.Metadata)
	meta.Author.ID, meta.Author.Username = new(int64(22)), new("owner")
	c := discussionCollector{source: f, archive: f, batch: &discussionBatch{authors: make(map[int64]*authorLookup)}}
	var group sync.WaitGroup
	for _, project := range []int64{100, 101} {
		group.Go(func() {
			report := c.collect(t.Context(), upstream.RequestKey{Project: project}, meta)
			if report.Author.Profile != "fetched" || report.Author.Avatar != "fetch_failed" ||
				report.Author.Save != "saved" || !report.Comments.Complete {
				t.Errorf("report = %+v", report)
			}
		})
	}
	<-begin
	close(release)
	group.Wait()
	if profiles.Load() != 1 || avatars.Load() != 1 || saved.Load() != 2 {
		t.Fatalf("profiles=%d avatars=%d authors saved=%d", profiles.Load(), avatars.Load(), saved.Load())
	}
}

type discussionTransport func(*http.Request) (*http.Response, error)

func (f discussionTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWorkerFinishesAfterDiscussionWithReusedSource(t *testing.T) {
	t.Run("first publication", func(t *testing.T) { testWorkerFinishesAfterDiscussion(t, false) })
	t.Run("publication replay", func(t *testing.T) { testWorkerFinishesAfterDiscussion(t, true) })
}

func testWorkerFinishesAfterDiscussion(t *testing.T, replay bool) {
	t.Helper()
	db, run, scratch, archive, remote := workerWithPorts(t)
	started, release := make(chan struct{}), make(chan struct{})
	workerDone := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var published atomic.Bool
	var firstPublication string
	remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
		if replay {
			if firstPublication == "" {
				firstPublication = key
				return archiveapi.Receipt{}, &archiveapi.Error{Kind: archiveapi.Transient}
			}
			if key != firstPublication {
				return archiveapi.Receipt{}, errors.New("replay changed publication ID")
			}
		}
		var p archiveapi.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return archiveapi.Receipt{}, err
		}
		if p.Snapshot == nil || p.Snapshot.Kind != "reuse" || p.Source == nil {
			return archiveapi.Receipt{}, errors.New("expected reused snapshot")
		}
		published.Store(true)
		return archiveapi.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
			ObservationID: new(int64(1)), CommitID: new("existing-commit"), VersionID: &p.Source.SHA256}, nil
	}
	scratch.Client.Transport = discussionTransport(func(r *http.Request) (*http.Response, error) {
		status, body := http.StatusOK, ""
		switch {
		case r.URL.Path == "/meta/382035329":
			body = "{\"id\":382035329,\"public\":true,\"author\":{\"username\":\"owner\"},\"history\":{\"modified\":\"2026-01-02T00:00:00Z\"}}"
		case r.URL.Path == "/users/owner/projects/382035329/comments":
			if !published.Load() {
				return nil, errors.New("comments requested before publication")
			}
			close(started)
			select {
			case <-release:
				status, body = http.StatusForbidden, "{}"
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		default:
			return nil, fmt.Errorf("unexpected upstream route %s", r.URL.Path)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	w := newTestWorker(db, scratch, archive, remote)
	w.discussionArchive = discussionFixture{}
	if replay {
		if err := w.Run(ctx, run, 1, 1); err == nil || firstPublication == "" {
			t.Fatalf("expected a pending publication after the first run attempt, got %v", err)
		}
		expireTaskRetry(t, db, run)
	}
	go func() { workerDone <- w.Run(ctx, run, 1, 1) }()

	select {
	case <-started:
	case err := <-workerDone:
		t.Fatalf("worker exited before comments began: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var active bool
	err := db.QueryRowContext(ctx, `SELECT r.status='running' AND r.finished_at IS NULL
		AND t.status='collecting' AND t.finished_at IS NULL
		FROM sync.collection_runs r JOIN sync.collection_run_results t USING(run_id) WHERE run_id=$1`, run).Scan(&active)
	if err != nil || !active {
		t.Fatalf("active=%t, err=%v", active, err)
	}
	close(release)
	if err := <-workerDone; err != nil {
		t.Fatal(err)
	}

	var finished, ordered, audited bool
	var raw []byte
	err = db.QueryRowContext(ctx, `SELECT r.status='succeeded' AND t.status='complete' AND t.commit_id='existing-commit',
		r.finished_at >= t.finished_at, t.related_collection,
		EXISTS (SELECT 1 FROM sync.request_attempts a WHERE a.run_id=t.run_id AND a.project_id=t.project_id
			AND endpoint_kind='comments' AND http_status=403)
		FROM sync.collection_runs r JOIN sync.collection_run_results t USING(run_id) WHERE run_id=$1`, run).Scan(&finished, &ordered, &raw, &audited)
	if err != nil || !finished || !ordered || !audited {
		t.Fatalf("finished=%t ordered=%t audited=%t, err=%v", finished, ordered, audited, err)
	}
	var report syncapi.RelatedCollectionReport
	err = json.Unmarshal(raw, &report)
	if err != nil || report.Comments.Complete ||
		!slices.Equal(report.Comments.Failures, []syncapi.CommentCollectionFailure{{Stage: "roots_fetch", Reason: "http_403"}}) {
		t.Fatalf("related report=%s, err=%v", raw, err)
	}
	if w.discussionBatch != nil {
		t.Fatal("finished run retained the author cache")
	}
}
