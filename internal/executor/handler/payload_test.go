package handler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

func TestHandlersValidatePayloadAndRejectTrailingJSON(t *testing.T) {
	calls := 0
	h := Registry(Operations{Metadata: func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
		calls++
		return executor.Result{ResultRef: "results/7"}, nil
	}})[api.ProjectMetadata]
	dispatch := metadataDispatch()
	valid := string(dispatch.Payload)
	for _, tc := range []struct {
		data  string
		cause string
	}{
		{valid + "garbage", "trailing data"},
		{valid + "]", "trailing data"},
		{valid + "{}", "multiple JSON values"},
		{valid + "null", "multiple JSON values"},
		{`{"ProjectIDs":[7],"extra":true}`, "extra"},
		{`{"ProjectIDs":["7"]}`, "ProjectIDs"},
		{`{"project_id":7,"mode":"refresh"}`, "project_id"},
		{`{"project_id":7,"ProjectIDs":[8]}`, "project_id"},
		{`{"project_id":"7"}`, "project_id"},
		{`null`, "ProjectIDs"},
	} {
		dispatch.Payload = json.RawMessage(tc.data)
		_, err := h.Execute(t.Context(), dispatch, executor.Progress{})
		if !errors.Is(err, ErrInvalidPayload) || !strings.Contains(err.Error(), dispatch.TaskType) || !strings.Contains(err.Error(), tc.cause) {
			t.Fatalf("参数 %s 未返回类型和原因: %v", tc.data, err)
		}
		var syntax *json.SyntaxError
		if tc.cause == "trailing data" && !errors.As(err, &syntax) {
			t.Fatalf("未保留尾部语法错误: %v", err)
		}
		var mismatch *json.UnmarshalTypeError
		if tc.cause == "ProjectIDs" && tc.data != "null" && !errors.As(err, &mismatch) {
			t.Fatalf("未保留字段类型错误: %v", err)
		}
	}
	dispatch.Payload = json.RawMessage(`{"project_id":7}`)
	if _, err := h.Execute(t.Context(), dispatch, executor.Progress{}); err != nil || calls != 1 {
		t.Fatal(err, calls)
	}
	calls = 0
	dispatch.Payload = json.RawMessage(valid + " \r\n\t")
	if _, err := h.Execute(t.Context(), dispatch, executor.Progress{}); err != nil || calls != 1 {
		t.Fatalf("应只执行带尾部空白的合法参数，实际 %d 次: %v", calls, err)
	}
}

func rejectCall[P taskPayload](context.Context, P, executor.Progress) (executor.Result, error) {
	return executor.Result{}, errors.New("unexpected operation call")
}

func TestInvalidPayloadStopsBeforeOperation(t *testing.T) {
	handlers := Registry(Operations{
		Metadata: rejectCall[ProjectMetadataPayload],
		Archive:  rejectCall[ProjectArchivePayload],
		Comments: rejectCall[CommentsPagePayload],
		Collect:  rejectCall[AssetCollectPayload],
		Repair:   rejectCall[AssetRepairPayload],
	})
	const comments = `{"ProjectID":7,"Stream":"roots","PageSize":40,`
	const repair = `{"ProjectID":7,"VersionKey":"` + version + `","AssetMD5Ext":"`
	for _, tc := range []struct {
		kind  api.TaskType
		data  string
		field string
	}{
		{api.ProjectMetadata, `{}`, "Range"},
		{api.ProjectMetadata, `{"Range":{"Low":1,"High":7},"ProjectIDs":[1]}`, "ProjectIDs"},
		{api.ProjectMetadata, `{"Range":{"Low":7,"High":1}}`, "Range"},
		{api.ProjectMetadata, `{"Range":{"Low":1,"High":1000001}}`, "Range"},
		{api.ProjectMetadata, `{"ProjectIDs":[0]}`, "ProjectIDs"},
		{api.ProjectMetadata, `{"ProjectIDs":[9223372036854775807]}`, "ProjectIDs"},
		{api.ProjectMetadata, `{"ProjectIDs":[2,2]}`, "ProjectIDs"},
		{api.ProjectMetadata, `{"ProjectIDs":[7,2]}`, "ProjectIDs"},
		{api.ProjectMetadata, `{"ProjectIDs":[7],"RecoveryRef":" "}`, "RecoveryRef"},
		{api.ProjectArchive, `{"ProjectID":0,"VersionKey":"obs:7"}`, "ProjectID"},
		{api.ProjectArchive, `{"ProjectID":7}`, "VersionKey"},
		{api.ProjectArchive, `{"ProjectID":7,"VersionKey":"obs: ","RecoveryRef":"saved"}`, "VersionKey"},
		{api.ProjectArchive, `{"ProjectID":7,"VersionKey":"latest"}`, "VersionKey"},
		{api.CommentsPage, `{"ProjectID":-1,"Stream":"roots","PageSize":40}`, "ProjectID"},
		{api.CommentsPage, `{"ProjectID":7,"Stream":"replies","PageSize":40}`, "Stream"},
		{api.CommentsPage, `{"ProjectID":7,"Stream":"roots","PageSize":1000000000}`, "PageSize"},
		{api.CommentsPage, comments + `"Cursor":" "}`, "Cursor"},
		{api.CommentsPage, comments + `"StopAtCommentID":0}`, "StopAtCommentID"},
		{api.CommentsPage, comments + `"Offset":40}`, "Offset"},
		{api.CommentsPage, comments + `"Username":" "}`, "Username"},
		{api.AssetCollect, `{"Kind":"avatar","Avatar":{"ProjectID":7,"UserID":22,"Username":"creator"},"Project":{}}`, "kind"},
		{api.AssetCollect, `{"Kind":"avatar","Avatar":{"ProjectID":7,"UserID":0,"Username":"creator"}}`, "kind"},
		{api.AssetRepair, `{"ProjectID":0}`, "ProjectID"},
		{api.AssetRepair, `{"ProjectID":7,"VersionKey":"obs:7"}`, "VersionKey"},
		{api.AssetRepair, repair + ` "}`, "AssetMD5Ext"},
		{api.AssetRepair, repair + `../` + asset + `"}`, "AssetMD5Ext"},
		{api.AssetRepair, repair + asset + `\\file"}`, "AssetMD5Ext"},
		{api.AssetRepair, repair + asset + `.png"}`, "AssetMD5Ext"},
	} {
		_, err := handlers[tc.kind].Execute(t.Context(), api.Dispatch{TaskType: string(tc.kind), Payload: json.RawMessage(tc.data)}, executor.Progress{})
		if !errors.Is(err, ErrInvalidPayload) || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s 应在调用操作前拒绝字段 %s: %s，得到 %v", tc.kind, tc.field, tc.data, err)
		}
	}
}
