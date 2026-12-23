package schedulerapi

import (
	"encoding/json"
	"reflect"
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
		"scratch.project.metadata.v1": ProjectMetadata,
		"scratch.project.archive.v1":  ProjectArchive,
		"scratch.comments.page.v1":    CommentsPage,
		"scratch.asset.repair.v1":     AssetRepair,
	} {
		if string(typ) != name || !typ.Valid() {
			t.Errorf("任务类型 %q 应识别为 %q", typ, name)
		}
		raw, err := json.Marshal(typ)
		if err != nil || string(raw) != `"`+name+`"` {
			t.Fatalf("任务类型编码错误: %s, %v", raw, err)
		}
		var got TaskType
		if err := json.Unmarshal(raw, &got); err != nil || got != typ {
			t.Fatalf("任务类型往返后为 %q: %v", got, err)
		}
	}
	for _, typ := range []TaskType{"", "project.metadata", "scratch.project.metadata.v2", "unknown.operation"} {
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
	checkRoundTrip := func() {
		t.Helper()
		data, err := json.Marshal(feedback)
		if err != nil {
			t.Fatal(err)
		}
		var got ValueFeedback
		if err := json.Unmarshal(data, &got); err != nil || !reflect.DeepEqual(got, feedback) {
			t.Fatalf("价值反馈往返后为 %+v: %v", got, err)
		}
	}
	checkRoundTrip()
	// 没有新增数据时仍需表达零收益，明细可以省略。
	feedback.ActualValue, feedback.Components = 0, nil
	raw, err := json.Marshal(feedback)
	if err != nil || !strings.Contains(string(raw), `"actual_value":0`) || strings.Contains(string(raw), `"components"`) {
		t.Fatalf("零收益反馈有误: %s, %v", raw, err)
	}
	checkRoundTrip()
}

func TestValueFeedbackEncodedSize(t *testing.T) {
	const prefix = `{"task_id":"t","attempt_id":"a","actual_value":2,"value_unit":"points","model_version":"m","components":`
	// 每个 <、>、& 在默认 JSON 编码中各占 6 字节，明细外壳占 11 字节。
	escaped := strings.Repeat("<>&", 3600)
	boundary := escaped + strings.Repeat("x", MaxValueComponentsBytes-11-len(escaped)*6)
	for _, tc := range []struct {
		name string
		text string
		size int
	}{
		{"评审复现", strings.Repeat("&", 11000), 66011},
		{"恰好达到上限", boundary, MaxValueComponentsBytes},
		{"超出一个字节", boundary + "x", MaxValueComponentsBytes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			detail := `{"text":"` + tc.text + `"}`
			f := ValueFeedback{TaskID: "t", AttemptID: "a", ActualValue: 2, ValueUnit: "points", ModelVersion: "m", Components: json.RawMessage(detail)}
			wantOK := tc.size <= MaxValueComponentsBytes
			if err := f.Validate(); (err == nil) != wantOK {
				t.Errorf("校验 %d 字节的明细结果有误: %v", tc.size, err)
			}
			var got ValueFeedback
			if err := json.Unmarshal([]byte(prefix+detail+"}"), &got); (err == nil) != wantOK {
				t.Errorf("接收未转义明细的结果有误: %v", err)
			}
			data, err := json.Marshal(f)
			if (err == nil) != wantOK {
				t.Fatalf("编码 %d 字节的明细结果有误: %v", tc.size, err)
			}
			if !wantOK {
				return
			}
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			var value struct{ Text string }
			if err := json.Unmarshal(got.Components, &value); err != nil || value.Text != tc.text || len(got.Components) != tc.size {
				t.Fatalf("往返后明细有误，长度 %d: %v", len(got.Components), err)
			}
		})
	}
}

func TestValueFeedbackCompactComponents(t *testing.T) {
	// 计量时去掉无关空白，明细中的同名字段与反馈顶层字段相互独立。
	detail := `{` + strings.Repeat(" ", MaxValueComponentsBytes) + `"actual_value":1}`
	f := ValueFeedback{TaskID: "t", AttemptID: "a", ActualValue: 2, ValueUnit: "points", ModelVersion: "m", Components: json.RawMessage(detail)}
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	var got ValueFeedback
	if err := json.Unmarshal(data, &got); err != nil || got.ActualValue != 2 || string(got.Components) != `{"actual_value":1}` {
		t.Fatalf("压缩后的收益明细有误: %v", err)
	}
}

func TestValueFeedbackInvalidInput(t *testing.T) {
	const input = `{"task_id":"t","attempt_id":"a","actual_value":3,"value_unit":"points","model_version":"m"}`
	for _, tc := range []struct{ old, replacement string }{
		{`"actual_value":3`, `"actual_value":-1,"actual_value":2`},
		{`"task_id":"t"`, `"task_id":"first","task_id":"t"`},
		{`"task_id":"t"`, `"task_id":"first","task_\u0069d":"t"`},
		{`"attempt_id":"a"`, `"attempt_id":"a","attempt_id":"a"`},
		{`"actual_value":3`, `"actual_value":3,"ACTUAL_VALUE":2`},
		{`"points"`, `"points","value_unit":"items"`},
		{`"m"`, `"m","model_version":"n"`},
		{`"m"`, `"m","components":{},"components":[]`},
		{`"actual_value":3,`, ""},
		{`"actual_value":3`, `"actual_value":null`},
		{`"actual_value":3`, `"actual_value":-1`},
		{`"actual_value":3`, `"actual_value":0.5`},
		{`"t"`, `" "`},
		{`"a"`, `""`},
		{`"points"`, `" "`},
		{`"m"`, `null`},
	} {
		data := strings.Replace(input, tc.old, tc.replacement, 1)
		previous := ValueFeedback{TaskID: "previous"}
		got := previous
		if err := json.Unmarshal([]byte(data), &got); err == nil || !reflect.DeepEqual(got, previous) {
			t.Errorf("非法输入被接受或覆盖了原值: %s", data)
		}
	}
	var feedback ValueFeedback
	if err := json.Unmarshal([]byte(input), &feedback); err != nil {
		t.Fatal(err)
	}
	feedback.Components = json.RawMessage(`{`)
	if feedback.Validate() == nil {
		t.Error("直接构造的非法明细通过了校验")
	}
	for _, n := range []int{MaxValueComponentsBytes, MaxValueComponentsBytes + 1} {
		detail := `"` + strings.Repeat("x", n-2) + `"`
		data := strings.TrimSuffix(input, "}") + `,"components":` + detail + `}`
		err := json.Unmarshal([]byte(data), &feedback)
		if (err == nil) != (n == MaxValueComponentsBytes) {
			t.Fatalf("收益明细长度 %d 的校验结果有误: %v", n, err)
		}
	}
}
