package schedulerapi

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestResourceVector(t *testing.T) {
	var v ResourceVector
	if err := json.Unmarshal([]byte(`{"http_requests":0,"worker_ms":20000,"download_bytes":10}`), &v); err != nil {
		t.Fatal(err)
	}
	if n, ok := v[HTTPRequests]; !ok || n != 0 || v[WorkerMS] != 20000 {
		t.Fatal(v)
	}
	if _, ok := v[UploadBytes]; ok {
		t.Fatal("missing upload converted to zero")
	}
	for _, input := range []string{
		`{"worker_ms":null}`, `{"download_bytes":-1}`, `{"upload_bytes":1.5}`,
		`{"cpu_millis":1}`, `{"slot_ms":1}`, `{"http_rps":250}`, `{"worker_ms":9223372036854775808}`,
	} {
		if json.Unmarshal([]byte(input), &v) == nil {
			t.Fatalf("accepted %s", input)
		}
	}
	if err := json.Unmarshal([]byte("null"), &v); err != nil || v != nil {
		t.Fatalf("missing usage: %v %v", v, err)
	}
}

func TestTimeAndResultContract(t *testing.T) {
	var spec TaskSpec
	if err := json.Unmarshal([]byte(`{"task_type":"item.v1","estimated_duration_ms":5000,"estimated_usage":{"worker_ms":20000},"eligible_at":"2026-01-01T00:00:00Z"}`), &spec); err != nil {
		t.Fatal(err)
	}
	if spec.EstimatedDurationMS == nil || *spec.EstimatedDurationMS != 5000 || spec.EstimatedUsage[WorkerMS] != 20000 || spec.DueAt != nil {
		t.Fatal(spec)
	}
	var report ExecutionReport
	if err := json.Unmarshal([]byte(`{"dispatch_id":"d","state":"succeeded","duration_ms":5000,"sequence":2,"actual_usage":{"worker_ms":20000}}`), &report); err != nil {
		t.Fatal(err)
	}
	if report.DispatchID != "d" || report.Sequence != 2 || report.DurationMS == nil || *report.DurationMS != 5000 {
		t.Fatal(report)
	}
	result := TaskResult{
		ActualUsage:      ResourceVector{WorkerMS: 22000},
		ActualDurationMS: report.DurationMS,
	}
	for _, value := range []any{TaskSnapshot{TaskResult: result}, Event{TaskResult: result}} {
		raw, err := json.Marshal(value)
		if err != nil || !strings.Contains(string(raw), `"actual_duration_ms":5000`) || !strings.Contains(string(raw), `"actual_usage":{"worker_ms":22000}`) {
			t.Fatalf("unexpected result %s: %v", raw, err)
		}
	}
	raw, err := json.Marshal(Event{TaskStatus: TaskFailed})
	if err != nil || strings.Contains(string(raw), "actual_duration_ms") {
		t.Fatalf("missing duration: %s %v", raw, err)
	}
}
