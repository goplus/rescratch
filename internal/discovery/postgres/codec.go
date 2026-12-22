package postgres

import (
	"encoding/json"
	"fmt"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type usageJSON struct {
	HTTPRequests  *d.RequestCount `json:"http_requests,omitempty"`
	DownloadBytes *d.ByteCount    `json:"download_bytes,omitempty"`
	UploadBytes   *d.ByteCount    `json:"upload_bytes,omitempty"`
	WorkerMS      *d.Milliseconds `json:"worker_ms,omitempty"`
}

func usageOut(u d.Usage) usageJSON {
	return usageJSON{u.HTTPRequests, u.DownloadBytes, u.UploadBytes, u.WorkerMS}
}
func (u usageJSON) domain() d.Usage {
	return d.Usage{HTTPRequests: u.HTTPRequests, DownloadBytes: u.DownloadBytes, UploadBytes: u.UploadBytes, WorkerMS: u.WorkerMS}
}

type metadataJSON struct {
	StartID     *d.ProjectID   `json:"start_id,omitempty"`
	EndID       *d.ProjectID   `json:"end_id,omitempty"`
	ProjectIDs  []d.ProjectID  `json:"project_ids,omitempty"`
	RecoveryRef *d.RecoveryRef `json:"recovery_ref,omitempty"`
}
type specJSON struct {
	Submitter      d.Submitter     `json:"submitter"`
	WorkKey        d.WorkKey       `json:"work_key"`
	DedupeKey      *d.DedupeKey    `json:"dedupe_key,omitempty"`
	TaskType       d.TaskType      `json:"task_type"`
	Group          d.Group         `json:"group"`
	Payload        metadataJSON    `json:"payload"`
	ExpectedValue  d.ExpectedValue `json:"expected_value"`
	EstimatedUsage usageJSON       `json:"estimated_usage"`
	Duration       *d.Milliseconds `json:"estimated_duration_ms,omitempty"`
	EligibleAt     time.Time       `json:"eligible_at"`
	DueAt          *time.Time      `json:"due_at,omitempty"`
	ExpiresAt      *time.Time      `json:"expires_at,omitempty"`
}

func encodeSpec(s d.TaskSpec) ([]byte, error) {
	p, ok := s.Payload.(d.MetadataPayload)
	if !ok {
		return nil, fmt.Errorf("unsupported persisted task type")
	}
	payload := metadataJSON{ProjectIDs: p.ProjectIDs, RecoveryRef: p.RecoveryRef}
	if p.Range != nil {
		payload.StartID = &p.Range.Low
		payload.EndID = &p.Range.High
	}
	return json.Marshal(specJSON{s.Submitter, s.WorkKey, s.DedupeKey, s.TaskType, s.Group, payload, s.ExpectedValue, usageOut(s.EstimatedUsage), s.EstimatedDurationMS, s.EligibleAt, s.DueAt, s.ExpiresAt})
}
func decodeSpec(raw []byte) (d.TaskSpec, error) {
	var w specJSON
	if err := json.Unmarshal(raw, &w); err != nil {
		return d.TaskSpec{}, err
	}
	p := d.MetadataPayload{ProjectIDs: w.Payload.ProjectIDs, RecoveryRef: w.Payload.RecoveryRef}
	if w.Payload.StartID != nil && w.Payload.EndID != nil {
		p.Range = &d.IDRange{Low: *w.Payload.StartID, High: *w.Payload.EndID}
	}
	s := d.TaskSpec{Submitter: w.Submitter, WorkKey: w.WorkKey, DedupeKey: w.DedupeKey, TaskType: w.TaskType, Group: w.Group, Payload: p, ExpectedValue: w.ExpectedValue, EstimatedUsage: w.EstimatedUsage.domain(), EstimatedDurationMS: w.Duration, EligibleAt: w.EligibleAt, DueAt: w.DueAt, ExpiresAt: w.ExpiresAt}
	return s, s.Validate()
}

type estimateJSON struct {
	Formula d.RuleVersion        `json:"formula"`
	Unit    d.ValueUnit          `json:"unit"`
	Scale   d.ValueScale         `json:"scale"`
	AsOf    time.Time            `json:"as_of"`
	Inputs  d.ScanEstimateInputs `json:"inputs"`
}

func encodeEstimate(e d.Estimate) ([]byte, error) {
	inputs, ok := e.Inputs.(d.ScanEstimateInputs)
	if !ok {
		return nil, fmt.Errorf("unsupported estimate inputs")
	}
	return json.Marshal(estimateJSON{e.Formula, e.Unit, e.Scale, e.AsOf, inputs})
}
func decodeEstimate(raw []byte) (d.Estimate, error) {
	var w estimateJSON
	err := json.Unmarshal(raw, &w)
	return d.Estimate{Formula: w.Formula, Unit: w.Unit, Scale: w.Scale, AsOf: w.AsOf, Inputs: w.Inputs}, err
}

type factsJSON struct {
	Conflict      bool               `json:"conflict,omitempty"`
	Version       d.FactsVersion     `json:"version"`
	OccurredAt    time.Time          `json:"occurred_at"`
	ErrorCode     *d.ErrorCode       `json:"error_code,omitempty"`
	ActualUsage   *usageJSON         `json:"actual_usage,omitempty"`
	Duration      *d.Milliseconds    `json:"actual_duration_ms,omitempty"`
	Metadata      *d.MetadataFacts   `json:"metadata,omitempty"`
	Items         []d.MetadataResult `json:"items,omitempty"`
	RecoveryItems []d.MetadataResult `json:"recovery_items,omitempty"`
}

func factsOut(f d.EventFacts) factsJSON {
	w := factsJSON{Version: f.Version, OccurredAt: f.OccurredAt, ErrorCode: f.ErrorCode, Duration: f.ActualDurationMS, Metadata: f.Metadata}
	if f.ActualUsage != nil {
		u := usageOut(*f.ActualUsage)
		w.ActualUsage = &u
	}
	return w
}
func (f factsJSON) domain() d.EventFacts {
	out := d.EventFacts{Version: f.Version, OccurredAt: f.OccurredAt, ErrorCode: f.ErrorCode, ActualDurationMS: f.Duration, Metadata: f.Metadata}
	if f.ActualUsage != nil {
		u := f.ActualUsage.domain()
		out.ActualUsage = &u
	}
	return out
}
