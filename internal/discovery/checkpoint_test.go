package discovery_test

import (
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestScanRejectsBrokenPrefix(t *testing.T) {
	w := d.ScanWindow{Range: 7, Round: 1, IDs: []d.ProjectID{101, 100, 98}}
	for name, breakReply := range map[string]func(*d.ScanAdmission){
		"missing":       func(a *d.ScanAdmission) { a.Items = a.Items[:2] },
		"wrong group":   func(a *d.ScanAdmission) { a.Group = d.GroupRescan },
		"wrong key":     func(a *d.ScanAdmission) { a.Items[0].Key = w.Key(100) },
		"blank task":    func(a *d.ScanAdmission) { a.Items[0].Task = "" },
		"invalid count": func(a *d.ScanAdmission) { a.AcceptedCount = 4 },
		"duplicate task": func(a *d.ScanAdmission) {
			a.AcceptedCount = 2
			a.Items[1] = d.ScanReply{Key: w.Key(100), Status: "accepted", Task: "t101"}
		},
		"hole":            func(a *d.ScanAdmission) { a.Items[2].Status = "accepted"; a.Items[2].Task = "t98" },
		"missing backoff": func(a *d.ScanAdmission) { a.RetryAfter = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			a := d.ScanAdmission{Group: d.GroupDiscovery, AcceptedCount: 1, RetryAfter: time.Second, Items: []d.ScanReply{
				{Key: w.Key(101), Task: "t101", Status: "accepted"},
				{Key: w.Key(100), Status: "rejected", Code: "QUEUE_FULL"},
				{Key: w.Key(98), Status: "not_attempted"},
			}}
			if err := w.CheckPrefix(a); err != nil {
				t.Fatal(err)
			}
			breakReply(&a)
			if err := w.CheckPrefix(a); err == nil {
				t.Fatal("invalid response advanced the cursor")
			}
		})
	}
}
