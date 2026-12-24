package archive

import "time"

type MetricsBatchReadRequest struct {
	ProjectIDs []int64   `json:"projectIds"`
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	Fields     []string  `json:"fields"`
	Limit      int       `json:"limit"`
	Cursor     *string   `json:"cursor"`
}
type MetricsBatchReadSample struct {
	ObservationID int64     `json:"observationId"`
	ObservedAt    time.Time `json:"observedAt"`
	Views         *int64    `json:"views"`
	Loves         *int64    `json:"loves"`
	Favorites     *int64    `json:"favorites"`
}
type MetricsBatchReadItem struct {
	ProjectID int64                    `json:"projectId"`
	Status    string                   `json:"status"`
	Samples   []MetricsBatchReadSample `json:"samples"`
}
type MetricsBatchReadResponse struct {
	Items      []MetricsBatchReadItem `json:"items"`
	NextCursor *string                `json:"nextCursor"`
}
