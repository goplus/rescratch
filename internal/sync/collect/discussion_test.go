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
	avatar     func() ([]byte, error)
	saveAvatar func(int64) error
	comments   func(offset int) ([]upstream.Comment, error)
	saveAuthor func(archiveapi.Author) error
	savePage   func(archiveapi.CommentPage) (archiveapi.PageResult, error)
}

func (f discussionFixture) Avatar(context.Context, upstream.RequestKey, int64, int) ([]byte, error) {
	return f.avatar()
}

func (f discussionFixture) Comments(_ context.Context, _ upstream.RequestKey, _ string, offset int) ([]upstream.Comment, error) {
	return f.comments(offset)
}

func (f discussionFixture) SaveAuthor(_ context.Context, _ int64, a archiveapi.Author) (archiveapi.AuthorResult, error) {
	return archiveapi.AuthorResult{MissingAvatar: true}, f.saveAuthor(a)
}

func (f discussionFixture) SaveCommentPage(_ context.Context, _ int64, p archiveapi.CommentPage) (archiveapi.PageResult, error) {
	return f.savePage(p)
}

func (f discussionFixture) SaveCommenterAvatar(_ context.Context, _ int64, id int64, _ []byte) error {
	return f.saveAvatar(id)
}

func TestDiscussionWindow(t *testing.T) {
	for _, n := range []int{0, 39, 40, 41, 80, 81, -1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			var offsets []int
			var downloaded, saved int
			f := discussionFixture{
				comments: func(offset int) ([]upstream.Comment, error) {
					offsets = append(offsets, offset)
					if n < 0 && offset == 40 {
						return nil, errors.New("second page")
					}
					size := 40
					if n >= 0 {
						size = min(40, n-offset)
					}
					rows := make([]upstream.Comment, size)
					for i := range rows {
						rows[i] = upstream.Comment{Comment: archiveapi.Comment{CommentID: int64(i + 1), UserID: 21}, AvatarAvailable: true}
					}
					return rows, nil
				},
				savePage: func(p archiveapi.CommentPage) (archiveapi.PageResult, error) {
					return archiveapi.PageResult{Duplicate: len(p.Items), MissingAvatarUserIDs: []int64{21}}, nil
				},
				avatar: func() ([]byte, error) { downloaded++; return []byte{1}, nil },
				saveAvatar: func(id int64) error {
					if id != 21 {
						t.Fatal(id)
					}
					saved++
					return nil
				},
			}
			c := discussionCollector{source: f, archive: f, batch: &discussionBatch{authors: make(map[int64]*authorLookup)}}
			meta := new(archiveapi.Metadata)
			meta.Author.Username = new("owner")
			report := c.collect(t.Context(), upstream.RequestKey{Project: 100}, meta).Comments
			want := []int{0}
			if n >= 40 || n < 0 {
				want = append(want, 40)
			}
			rows := min(80, n)
			if n < 0 {
				rows = 40
			}
			if !slices.Equal(offsets, want) || report.Roots.Duplicate != rows || report.Complete != (n >= 0) || downloaded != min(rows, 1) || saved != downloaded {
				t.Fatalf("offsets=%v report=%+v downloaded=%d saved=%d", offsets, report, downloaded, saved)
			}
		})
	}
}

func TestDiscussionDeduplicatesAvatarAndKeepsIdentityAfterAvatarFailure(t *testing.T) {
	var avatars, saved atomic.Int32
	begin, release := make(chan struct{}), make(chan struct{})
	f := discussionFixture{
		avatar: func() ([]byte, error) {
			if avatars.Add(1) == 1 {
				close(begin)
			}
			<-release
			return nil, errors.New("avatar unavailable")
		},
		saveAuthor: func(a archiveapi.Author) error {
			if a.UserID == 22 && a.Username == "owner" && a.Avatar == nil {
				saved.Add(1)
			}
			return nil
		},
		comments: func(int) ([]upstream.Comment, error) { return nil, nil },
	}
	meta := new(archiveapi.Metadata)
	meta.Author.ID, meta.Author.Username = new(int64(22)), new("owner")
	c := discussionCollector{source: f, archive: f, batch: &discussionBatch{authors: make(map[int64]*authorLookup)}}
	missing := c.collect(t.Context(), upstream.RequestKey{Project: 99}, meta)
	if missing.Author.Avatar != "unavailable" || missing.Author.Save != "saved" || avatars.Load() != 0 {
		t.Fatalf("missing avatar: %+v", missing)
	}
	meta.Author.AvatarAvailable = true
	var group sync.WaitGroup
	for _, project := range []int64{100, 101} {
		group.Go(func() {
			report := c.collect(t.Context(), upstream.RequestKey{Project: project}, meta)
			if report.Author.Avatar != "fetch_failed" ||
				report.Author.Save != "saved" || !report.Comments.Complete {
				t.Errorf("report = %+v", report)
			}
		})
	}
	<-begin
	close(release)
	group.Wait()
	if avatars.Load() != 1 || saved.Load() != 3 {
		t.Fatalf("avatars=%d authors saved=%d", avatars.Load(), saved.Load())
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
		if p.Metrics == nil || p.Metrics.Loves == nil || *p.Metrics.Loves != 17 || p.Metrics.Favorites == nil || *p.Metrics.Favorites != 0 || p.Metrics.Views == nil || *p.Metrics.Views != 100 {
			return archiveapi.Receipt{}, errors.New("missing fresh metrics on reused source")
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
			body = "{\"id\":382035329,\"public\":true,\"stats\":{\"loves\":17,\"favorites\":0,\"views\":100},\"author\":{\"username\":\"owner\"},\"history\":{\"modified\":\"2026-01-02T00:00:00Z\"}}"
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
