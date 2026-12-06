package catalog

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

// These requests were encoded by Sync at 2491f18. Their bytes are also used
// in Git Server's replay tests for receipts stored by that version.
func TestPublicationWireFormat(t *testing.T) {
	for _, name := range []string{"first-publication", "reuse-publication"} {
		t.Run(name, func(t *testing.T) {
			saved, err := os.ReadFile("testdata/" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			saved = bytes.TrimSpace(saved)
			var p Publication
			if err := json.Unmarshal(saved, &p); err != nil {
				t.Fatal(err)
			}
			got, err := MarshalPublication(p)
			if err != nil || !bytes.Equal(got, saved) {
				t.Fatalf("changed wire request: %s; error: %v", got, err)
			}
		})
	}
}
