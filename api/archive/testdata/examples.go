// Package repositorytest contains fixed HTTP exchanges shared by the client and server tests.
package repositorytest

import (
	"encoding/json"
	"reflect"
	"testing"
)

const EmptySHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

var Exchanges = []struct {
	Name, Method, Path, Request string
	Status                      int
	Response                    string
}{
	{"check empty object", "POST", "/objects/check",
		`{"objects":[{"algorithm":"sha256","digest":"` + EmptySHA + `"}]}`, 200,
		`{"available":[{"algorithm":"sha256","digest":"` + EmptySHA + `","sha256":"` + EmptySHA + `","size":0}],"missing":[]}`},
	{"null files", "PUT", "/operations/invalid",
		`{"mode":"main","expectedHead":null,"files":null,"message":""}`, 400,
		`{"code":"INVALID_ARGUMENT","message":"invalid storage argument","requestId":"request-id"}`},
	{"stale head", "PUT", "/operations/stale",
		`{"mode":"main","expectedHead":"older","files":[],"message":""}`, 409,
		`{"code":"REF_CONFLICT","message":"main ref does not match expected head","requestId":"request-id","details":{"currentHead":null}}`},
	{"first snapshot", "PUT", "/operations/first",
		`{"mode":"main","expectedHead":null,"files":[{"path":"empty","sha256":"` + EmptySHA + `","size":0}],"message":""}`, 201,
		`{"operationId":"first","commitId":"commit-id","treeDigest":"21c194ba7dfac8d0fb5724eebc869173fb508f257e775b17cab3a9e943430816","ref":"refs/heads/main","previousCommitId":null}`},
}

func CheckJSON(t *testing.T, got, want string) {
	t.Helper()
	var actual, expected any
	if json.Unmarshal([]byte(got), &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil || !reflect.DeepEqual(actual, expected) {
		t.Errorf("JSON mismatch\ngot  %s\nwant %s", got, want)
	}
}
