// Package fixture 提供显式启用的本地协议样例，不访问 Core、Scratch 或 Archive。
package fixture

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type Client struct {
	Store d.Repository // 从发现侧原单构造可重复读取的模拟结果
}

func ptr[T any](v T) *T { return &v }

func (c Client) SubmitTask(_ context.Context, s d.TaskSpec) (d.Feedback, error) {
	return d.Feedback{
		Kind:    d.Accepted,
		WorkKey: s.WorkKey,
		Group:   s.Group,
		TaskID:  d.TaskID(s.WorkKey),
	}, nil
}

func (c Client) WatchEvents(_ context.Context, cursor d.EventCursor) (d.EventPage, error) {
	return d.EventPage{NextCursor: cursor.NextCursor}, nil
}

func (c Client) GetTask(ctx context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	s, err := c.Store.SubmissionForTask(ctx, id)
	if err != nil {
		return d.TaskSnapshot{}, err
	}
	if s == nil {
		return d.TaskSnapshot{}, fmt.Errorf("fixture task not found")
	}
	p := s.Spec.Payload.(d.MetadataPayload)
	count := len(p.ProjectIDs)
	if p.Range != nil {
		count = int(p.Range.High - p.Range.Low + 1)
	}
	req := d.RequestCount(count)
	if p.RecoveryRef != nil {
		req = 0
	}
	event := d.InboxEvent{
		ID:         d.EventID("fixture:" + id),
		TaskID:     id,
		ResultRef:  ptr(d.ResultRef(id)),
		TaskStatus: d.TaskSucceeded,
		Facts: d.EventFacts{
			Version:    1,
			OccurredAt: s.CreatedAt,
			ActualUsage: &d.Usage{
				HTTPRequests:  &req,
				DownloadBytes: ptr(d.ByteCount(count * 4096)),
				UploadBytes:   ptr(d.ByteCount(count * 3277)),
				WorkerMS:      ptr(d.Milliseconds(count * 240)),
			},
		},
	}
	return d.TaskSnapshot{
		TaskID:   id,
		Terminal: &event,
	}, nil
}

func (c Client) ReadResult(ctx context.Context, ref d.ResultRef, cursor *d.Cursor, limit int) (d.ResultPage, error) {
	s, err := c.Store.SubmissionForTask(ctx, d.TaskID(ref))
	if err != nil {
		return d.ResultPage{}, err
	}
	if s == nil {
		return d.ResultPage{}, fmt.Errorf("fixture result not found")
	}
	p := s.Spec.Payload.(d.MetadataPayload)
	ids := p.ProjectIDs
	if p.Range != nil {
		ids = nil
		for id := p.Range.Low; id <= p.Range.High; id++ {
			ids = append(ids, id)
		}
	}
	offset := 0
	if cursor != nil {
		offset, err = strconv.Atoi(string(*cursor))
		if err != nil || offset < 0 || offset >= len(ids) {
			return d.ResultPage{}, fmt.Errorf("invalid fixture result cursor")
		}
	}
	end := min(len(ids), offset+limit)
	out := d.ResultPage{
		Version: 1,
		TaskID:  d.TaskID(ref),
	}
	for _, id := range ids[offset:end] {
		observed := s.CreatedAt
		if p.RecoveryRef != nil {
			_, raw, ok := strings.Cut(string(*p.RecoveryRef), "|")
			if !ok {
				return out, fmt.Errorf("invalid fixture recovery reference")
			}
			observed, err = time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				return out, err
			}
		}
		obs := d.ObservationRef(fmt.Sprintf("fixture-%d|%s", id, observed.Format(time.RFC3339Nano)))
		item := d.MetadataResult{
			ProjectID: id,
			Snapshot: &d.Observation{
				ObservationID: observed.UnixMicro(),
				ObservedAt:    observed,
				Metrics: d.Metrics{
					Views:     ptr(d.Count(id % 100)),
					Loves:     ptr(d.Count(id % 10)),
					Favorites: ptr(d.Count(id % 5)),
				},
			},
			Outcome:        d.OutcomeSaved,
			ObservedAt:     &observed,
			ObservationRef: &obs,
			ReceiptRef:     ptr(d.ReceiptRef("fixture-receipt:" + obs)),
			IndexedNew:     ptr(p.RecoveryRef == nil),
		}
		if s.Spec.Group == d.GroupRefresh {
			item.Changed = ptr(false)
			item.IndexedNew = ptr(false)
		}
		if p.Range != nil {
			switch {
			case id%100 < 19:
			case id%100 == 19:
				item.Outcome = d.OutcomeSaveFailed
				item.ReceiptRef = nil
				item.IndexedNew = nil
				item.RecoveryRef = ptr(d.RecoveryRef(obs))
				item.ErrorCode = ptr(d.ErrorCode("FIXTURE_SAVE_FAILED"))
			case id%100 < 98:
				item = d.MetadataResult{
					ProjectID:  id,
					Outcome:    d.OutcomeInaccessible,
					ObservedAt: &observed,
				}
			default:
				item = d.MetadataResult{
					ProjectID: id,
					Outcome:   d.OutcomeUnknown,
				}
			}
		}
		out.Items = append(out.Items, item)
	}
	if end < len(ids) {
		out.NextCursor = ptr(d.Cursor(strconv.Itoa(end)))
	}
	return out, nil
}

func (c Client) Defaults(_ context.Context, mode d.ExecutionMode) (d.UsageDefault, error) {
	download := d.ByteCount(4096)
	if mode == d.ExecutionSave {
		download = 0
	}
	return d.UsageDefault{
		Version:     "fixture-only.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			HTTPRequests:  ptr(d.RequestCount(1)),
			DownloadBytes: &download,
			UploadBytes:   ptr(d.ByteCount(3277)),
			WorkerMS:      ptr(d.Milliseconds(240)),
		},
	}, nil
}
