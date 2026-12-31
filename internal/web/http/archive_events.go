package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/web/query"
)

type ArchiveEventsReader interface {
	ListArchiveEvents(context.Context, query.ArchiveEventFilter) ([]query.ArchiveEventRow, error)
	CheckArchiveEvents(context.Context) error
}

const publicArchiveWindow = 24 * time.Hour

type archiveEventsCursor struct {
	Version     int        `json:"v"`
	Resource    string     `json:"resource"`
	Kind        string     `json:"kind"`
	From        *time.Time `json:"from"`
	To          time.Time  `json:"to"`
	PublishedAt time.Time  `json:"publishedAt"`
	ProjectID   int64      `json:"projectId"`
	VersionID   string     `json:"versionId"`
}

func archiveEventsQuery(q url.Values, now time.Time, public bool) (archiveEventsCursor, int, error) {
	const resource = "archive-events"
	c := archiveEventsCursor{Version: 2, Resource: resource, Kind: q.Get("kind")}
	if (c.Kind != "first_archive" && c.Kind != "new_version") || normalizePageLimit(q) != nil {
		return c, 0, errInvalidReportQuery
	}
	limit := 50
	if q.Has("limit") {
		limit, _ = strconv.Atoi(q.Get("limit"))
	}
	for _, name := range []string{"from", "to"} {
		if !q.Has(name) {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, q.Get(name))
		t = t.UTC()
		if err != nil || !archiveEventTimeValid(t) {
			return c, 0, errInvalidReportQuery
		}
		if name == "from" {
			c.From = &t
		} else {
			c.To = t
		}
	}

	if raw := q.Get("marker"); raw != "" {
		var marker archiveEventsCursor
		if len(raw) > 4096 {
			return c, 0, errInvalidReportMarker
		}
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &marker) != nil || marker.Version != c.Version ||
			marker.Resource != resource || marker.Kind != c.Kind || marker.ProjectID <= 0 || len(marker.VersionID) != 64 || !versionPattern.MatchString(marker.VersionID) ||
			!archiveEventTimeValid(marker.To) || !archiveEventTimeValid(marker.PublishedAt) ||
			marker.PublishedAt.Nanosecond()%1000 != 0 || !marker.PublishedAt.Before(marker.To) ||
			(marker.From != nil && (!archiveEventTimeValid(*marker.From) || marker.PublishedAt.Before(*marker.From))) ||
			(c.From != nil && (marker.From == nil || !c.From.Equal(*marker.From))) ||
			(q.Has("to") && !c.To.Equal(marker.To)) {
			return c, 0, errInvalidReportMarker
		}
		if public {
			from := marker.To.Add(-publicArchiveWindow)
			if !archiveEventTimeValid(from) || marker.From == nil || !marker.From.Equal(from) {
				return c, 0, errInvalidReportMarker
			}
		}
		marker.To = marker.To.UTC()
		marker.PublishedAt = marker.PublishedAt.UTC()
		if marker.From != nil {
			from := marker.From.UTC()
			marker.From = &from
		}
		return marker, limit, nil
	}
	if !q.Has("to") {
		c.To = now.UTC().Truncate(time.Microsecond)
	}
	if public {
		from := c.To.Add(-publicArchiveWindow)
		if !archiveEventTimeValid(from) {
			return c, 0, errInvalidReportQuery
		}
		c.From = &from
	}
	if c.From != nil && !c.From.Before(c.To) {
		return c, 0, errInvalidReportQuery
	}
	return c, limit, nil
}

func archiveEventTimeValid(t time.Time) bool {
	return t.UTC().Year() >= 1 && t.UTC().Year() <= 9999
}

func (s *server) archiveEvents(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		params := []string{"kind", "to", "limit", "marker"}
		if !public {
			params = append(params, "from")
		}
		q, err := queryValues(r, params...)
		if err != nil {
			s.readError(w, r, errInvalidReportQuery)
			return
		}
		cursor, limit, err := archiveEventsQuery(q, time.Now(), public)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if s.archiveReports == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		filter := query.ArchiveEventFilter{
			Kind:  cursor.Kind,
			To:    cursor.To.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond),
			Limit: limit + 1,
		}
		if cursor.From != nil {
			from := cursor.From.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
			filter.From = &from
		}
		if cursor.ProjectID != 0 {
			filter.Before = &query.ArchivePosition{PublishedAt: cursor.PublishedAt, ProjectID: cursor.ProjectID, VersionID: cursor.VersionID}
		}
		rows, err := s.archiveReports.ListArchiveEvents(r.Context(), filter)
		if err != nil {
			if errors.Is(err, ErrStorageUnavailable) {
				slog.Error("archive events query unavailable", "requestId", w.Header().Get("X-Request-ID"), "error", err)
			}
			s.readError(w, r, err)
			return
		}
		var next string
		if len(rows) > limit {
			rows = rows[:limit]
			last := rows[limit-1]
			cursor.PublishedAt, cursor.ProjectID, cursor.VersionID = last.PublishedAt, last.ProjectID, last.VersionID
			data, err := json.Marshal(cursor)
			if err != nil {
				s.readError(w, r, err)
				return
			}
			next = base64.RawURLEncoding.EncodeToString(data)
		}
		if public {
			items := make([]api.ArchiveEvent, 0, len(rows))
			for _, row := range rows {
				items = append(items, row.ArchiveEvent)
			}
			writeJSON(w, 200, api.ArchiveEventsPage[api.ArchiveEvent]{
				From: cursor.From, To: cursor.To, Items: items, Limit: limit, NextMarker: next,
			})
			return
		}
		items := make([]api.AdminArchiveEvent, 0, len(rows))
		for _, row := range rows {
			items = append(items, row.AdminArchiveEvent)
		}
		writeJSON(w, 200, api.ArchiveEventsPage[api.AdminArchiveEvent]{
			From: cursor.From, To: cursor.To, Items: items, Limit: limit, NextMarker: next,
		})
	}
}
