package webserver

import "testing"

func TestETagListParsing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
		etag   string
		match  bool
	}{
		{"strong", []string{`"hash"`}, `W/"hash"`, true},
		{"weak", []string{`W/"hash"`}, `"hash"`, true},
		{"list", []string{`"other", W/"hash"`}, `"hash"`, true},
		{"multiple headers", []string{`"other"`, `W/"hash"`}, `"hash"`, true},
		{"wildcard", []string{" \t*\t "}, `"hash"`, true},
		{"commas in tag", []string{`W/"a,b"`}, `"a,b"`, true},
		{"quoted asterisk", []string{`"*"`}, `"hash"`, false},
		{"embedded wildcard", []string{`"other,*,label"`}, `"hash"`, false},
		{"embedded quoted hash", []string{`"other,hash,label"`}, `"hash"`, false},
		{"wildcard mixed into list", []string{`"other", *`}, `"hash"`, false},
		{"wildcard across headers", []string{`"other"`, `*`}, `"hash"`, false},
		{"malformed suffix", []string{`"hash" garbage`}, `"hash"`, false},
		{"missing closing quote", []string{`"hash`}, `"hash"`, false},
		{"invalid whitespace", []string{`"ha sh"`}, `"hash"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchesETag(tc.values, tc.etag); got != tc.match {
				t.Fatalf("matchesETag(%q, %q)=%v, want %v", tc.values, tc.etag, got, tc.match)
			}
		})
	}
}
