package blobstream

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestValidate(t *testing.T) {
	corrupt := errors.New("object digest mismatch")
	for _, tc := range []struct {
		name  string
		input io.Reader
		size  int64
		want  error
	}{
		{"damage before data", iotest.ErrReader(corrupt), 2, corrupt},
		{"early EOF", strings.NewReader("a"), 2, io.ErrUnexpectedEOF},
		{"extra byte", strings.NewReader("abc"), 2, nil},
		{"final verification", io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(corrupt)), 2, corrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Validate(tc.input, tc.size)
			data, err := io.ReadAll(r)
			if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) || int64(len(data)) >= tc.size {
				t.Fatalf("returned %q, %v", data, err)
			}
		})
	}
}
