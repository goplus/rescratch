package web

import (
	"net/http"
	"strings"
	"testing"
)

func testPorts(r ProjectReader, objects BlobReader) Ports {
	files, _ := r.(HistoryReader)
	exports, _ := r.(ExportReader)
	marker, _ := r.(FileMarker)
	return Ports{ProjectReader: r, Objects: objects, Files: files, Exports: exports, Marker: marker}
}
func testBlobReader(r BlobReader) HandlerOption { return func(s *server) { s.archive = r } }

// Handler tests supply only the dependencies exercised by the selected route.
func testHandler(r ProjectReader, fixture bool, options ...HandlerOption) (http.Handler, error) {
	ports := testPorts(r, nil)
	if err := ports.validate(true); err != nil {
		return nil, err
	}
	return newHandler(ports, fixture, false, options...)
}

type testPortsReader struct {
	ProjectReader
	HistoryReader
	ExportReader
	FileMarker
	BlobReader
}

func TestRequiredPorts(t *testing.T) {
	r := &testPortsReader{}
	for _, tc := range []struct {
		name string
		omit func(*Ports)
	}{
		{"project", func(p *Ports) { p.ProjectReader = nil }}, {"objects", func(p *Ports) { p.Objects = nil }}, {"files", func(p *Ports) { p.Files = nil }}, {"marker", func(p *Ports) { p.Marker = nil }}, {"exports", func(p *Ports) { p.Exports = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPorts(r, r)
			tc.omit(&p)
			if _, err := NewHandler(p, false); err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("expected missing %s, got %v", tc.name, err)
			}
		})
	}
}
