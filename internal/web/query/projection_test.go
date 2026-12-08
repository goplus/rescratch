package query

import (
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
)

func TestProjectionFields(t *testing.T) {
	key := regexp.MustCompile(`(?:\(|,)\s*'([A-Za-z][A-Za-z0-9]*)'\s*,`)
	for _, tc := range []struct {
		name string
		sql  string
		dto  any
	}{
		{"currentVersion", currentVersionProjection, api.ProjectVersionResponse{}},
		{"projectList", projectListProjection, api.ProjectListItemResponse{}},
		{"projectDetail", projectDetailProjection, api.ProjectResponse{}},
		// 列表查询在 historyEventProjection 后追加 observationId。
		{"historyItem", historyListSQL, HistoryItem{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqlFields := make(map[string]bool)
			for _, match := range key.FindAllStringSubmatch(tc.sql, -1) {
				sqlFields[match[1]] = true
			}
			dtoFields := make(map[string]bool)
			collectJSONFields(reflect.TypeOf(tc.dto), dtoFields)
			onlySQL := fieldDifference(sqlFields, dtoFields)
			onlyDTO := fieldDifference(dtoFields, sqlFields)
			if len(onlySQL)+len(onlyDTO) > 0 {
				t.Fatalf("仅 SQL 有: %v\n仅 DTO 有: %v", onlySQL, onlyDTO)
			}
		})
	}
}

func collectJSONFields(typ reflect.Type, fields map[string]bool) {
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice {
		typ = typ.Elem()
	}
	if typ.Kind() != reflect.Struct {
		return
	}
	for field := range typ.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if !field.IsExported() || name == "-" || (name == "" && !field.Anonymous) {
			continue
		}
		if name != "" {
			fields[name] = true
		}
		collectJSONFields(field.Type, fields)
	}
}

func fieldDifference(a, b map[string]bool) []string {
	var diff []string
	for name := range a {
		if !b[name] {
			diff = append(diff, name)
		}
	}
	slices.Sort(diff)
	return diff
}
