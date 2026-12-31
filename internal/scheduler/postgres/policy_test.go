package postgres

import (
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestScoringCapacityRemovesZeroUsage(t *testing.T) {
	v := scoringCapacity(scheduler.Estimate{DurationMS: 0, Usage: map[string]int64{"http_requests": 2, "download_bytes": 0}})
	if v.DurationMS != 1 || len(v.Usage) != 1 || v.Usage["http_requests"] != 2 {
		t.Fatal(v)
	}
}

func TestPublishedPolicyRejectsEmptyDatabase(t *testing.T) {
	t.Skip("PublishedPolicy 已由 YAML 配置加载")
	db := testpostgres.New(t, "../../../migrations")
	if _, err := PublishedPolicy(t.Context(), db, time.Second); err == nil {
		t.Fatal("accepted empty scheduler policy")
	}
}
