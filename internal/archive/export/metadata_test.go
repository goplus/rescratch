package export

import (
	"strings"
	"testing"
)

func TestMetadataDepthLimit(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		valid       bool
	}{
		{"arrays at limit", `{"a":` + strings.Repeat("[", maxMetadataDepth-1) + `0` + strings.Repeat("]", maxMetadataDepth-1) + `}`, true},
		{"arrays above limit", `{"a":` + strings.Repeat("[", maxMetadataDepth) + `0` + strings.Repeat("]", maxMetadataDepth) + `}`, false},
		{"objects at limit", strings.Repeat(`{"a":`, maxMetadataDepth) + `0` + strings.Repeat("}", maxMetadataDepth), true},
		{"objects above limit", strings.Repeat(`{"a":`, maxMetadataDepth+1) + `0` + strings.Repeat("}", maxMetadataDepth+1), false},
		{"deep mixed containers", `{"a":` + strings.Repeat(`[{"a":`, 1000) + `0` + strings.Repeat(`}]`, 1000) + `}`, false},
		{"max size unclosed containers", `{"a":` + strings.Repeat("[", MaxMetadataBytes-5), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMetadata([]byte(tc.value))
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, got error %v", tc.valid, err)
			}
		})
	}
}
