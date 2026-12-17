package web

import "time"

type TrendsResponse struct {
	ProjectID int64        `json:"projectId"`
	TimeZone  string       `json:"timeZone"`
	Days      int          `json:"days"`
	Points    []TrendPoint `json:"points"`
}

type TrendPoint struct {
	Date      string     `json:"date"`
	SampledAt *time.Time `json:"sampledAt"`
	Loves     *int64     `json:"loves"`
	Favorites *int64     `json:"favorites"`
	Views     *int64     `json:"views"`
}
