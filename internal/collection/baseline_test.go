package collection

import (
	"github.com/goplus/rescratch/model"
	"testing"
	"time"
)

func TestBaselineControl(t *testing.T) {
	baseline := HourlyBaseline{}
	for _, k := range []model.EndpointKind{"metadata", "asset", "asset_backup", "thumbnail", "project_file"} {
		h := make([]int64, 24)
		for i := range h {
			h[i] = 100
		}
		baseline[k] = h
	}
	g, err := NewBaselineGate(1, baseline)
	if err != nil {
		t.Fatal(err)
	}
	status := int16(200)
	a := model.RequestAttempt{HTTPStatus: &status, RequestedAt: time.Now(), EndpointKind: model.EndpointAsset, DurationMS: 250}
	event := g.Observe(a, 0)
	if event == nil || event.Action != model.ControlActionThrottle || event.NewRPS != 0.5 {
		t.Fatalf("slow request: %+v", event)
	}
	if event = g.Observe(a, 0); event != nil {
		t.Fatalf("repeated throttle: %+v", event)
	}
	a.DurationMS = 301
	event = g.Observe(a, 0)
	if event == nil || event.Action != model.ControlActionPause || event.ResumeAt == nil || time.Until(*event.ResumeAt) < 9*time.Minute {
		t.Fatalf("pause: %+v", event)
	}
	g.blockedUntil = time.Now().Add(-time.Second)
	g.healthySince = time.Now().Add(-11 * time.Minute)
	a.DurationMS = 100
	if event = g.Observe(a, 0); event == nil || event.Action != model.ControlActionResume || event.NewRPS <= 0.25 {
		t.Fatalf("recovery: %+v", event)
	}
	baseline[model.EndpointAsset] = nil
	if _, err = NewBaselineGate(1, baseline); err == nil {
		t.Fatal("accepted incomplete baseline")
	}
}
