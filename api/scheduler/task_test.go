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

func TestExecutorTaskTypes(t *testing.T) {
	for name, typ := range map[string]TaskType{
		"project.metadata": ProjectMetadata,
		"project.archive":  ProjectArchive,
		"comments.page":    CommentsPage,
		"asset.repair":     AssetRepair,
	} {
		if string(typ) != name || !typ.Valid() {
			t.Errorf("任务类型 %q 应识别为 %q", typ, name)
		}
	}
	for _, typ := range []TaskType{"", "unknown.operation"} {
		if typ.Valid() {
			t.Errorf("错误接受了未知任务类型 %q", typ)
		}
	}
}

func TestValueFeedback(t *testing.T) {
	var feedback ValueFeedback
	const input = `{"task_id":"t","attempt_id":"a","actual_value":3,"value_unit":"new_comments","model_version":"scratch.v1","components":{"added":3}}`
	if err := json.Unmarshal([]byte(input), &feedback); err != nil {
		t.Fatal(err)
	}
	if feedback.TaskID != "t" || feedback.AttemptID != "a" || feedback.ActualValue != 3 ||
		feedback.ValueUnit != "new_comments" || feedback.ModelVersion != "scratch.v1" || string(feedback.Components) != `{"added":3}` {
		t.Fatalf("价值反馈字段有误: %+v", feedback)
	}
	// 没有新增数据时仍需表达零收益，明细可以省略。
	feedback.ActualValue, feedback.Components = 0, nil
	raw, err := json.Marshal(feedback)
	if err != nil || !strings.Contains(string(raw), `"actual_value":0`) || strings.Contains(string(raw), `"components"`) {
		t.Fatalf("零收益反馈有误: %s, %v", raw, err)
	}
}
