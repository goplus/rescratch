package coreclient

import (
	"context"
	"errors"

	"github.com/goplus/rescratch/internal/discovery"
)

// Defaults supplies Scheduler estimates to Discovery until the real result adapter is attached.
// ReadResult intentionally fails: Core stores only an opaque result_ref.
type Defaults struct {
	Values map[discovery.ExecutionMode]discovery.UsageDefault
}

func (d Defaults) Defaults(_ context.Context, mode discovery.ExecutionMode) (discovery.UsageDefault, error) {
	v, ok := d.Values[mode]
	if !ok {
		return discovery.UsageDefault{}, errors.New("missing discovery usage defaults")
	}
	return v, nil
}

func (Defaults) ReadResult(context.Context, discovery.ResultRef, *discovery.Cursor, int) (discovery.ResultPage, error) {
	return discovery.ResultPage{}, errors.New("discovery result adapter is not configured")
}
