package executor

import "testing"

func TestServiceURL(t *testing.T) {
	for _, raw := range []string{"http://localhost:8080", "https://executor.internal/"} {
		if _, err := ServiceURL(raw); err != nil {
			t.Errorf("ServiceURL(%q): %v", raw, err)
		}
	}
	for _, raw := range []string{"", "ftp://localhost", "http://", "http://user@localhost", "http://localhost/path", "http://localhost?x=1", "http://localhost#x"} {
		if _, err := ServiceURL(raw); err == nil {
			t.Errorf("ServiceURL(%q) accepted invalid URL", raw)
		}
	}
}

func TestValidHistoryToken(t *testing.T) {
	for _, token := range []string{"1234567890123456", "token with space", "short"} {
		if got := ValidHistoryToken(token); got != (len(token) >= 16 && token == "1234567890123456") {
			t.Errorf("ValidHistoryToken(%q) = %v", token, got)
		}
	}
}
