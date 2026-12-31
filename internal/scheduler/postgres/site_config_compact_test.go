package postgres

import (
	"database/sql"
	"errors"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
)

func TestCompactSiteConfigAndDefaults(t *testing.T) {
	db, err := sql.Open("postgres", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = ApplySiteConfig(t.Context(), db, scheduler.SiteConfig{}); err == nil {
		t.Fatal("accepted empty site configuration")
	}
	loaded, err := config.LoadScheduler("../../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err = ApplySiteConfig(t.Context(), db, siteconfig.FromConfig(loaded)); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSite(t.Context(), db, "scratch", "compact")
	if err != nil {
		t.Fatal(err)
	}
	defaults, err := s.GetUsageDefaults(t.Context(), "scratch.project.metadata.v1")
	if err != nil || defaults.Version == "" || defaults.Usage == nil {
		t.Fatalf("defaults=%+v err=%v", defaults, err)
	}
	if _, err = s.GetUsageDefaults(t.Context(), "missing"); !errors.Is(err, scheduler.ErrUnknownTaskType) {
		t.Fatal(err)
	}
	if err = bootstrap(t.Context(), nil, siteconfig.FromConfig(loaded)); err != nil {
		t.Fatal(err)
	}
	if _, err = readSubmissionPolicy(t.Context(), nil, api.TaskSpec{}); !errors.Is(err, scheduler.ErrUnknownTaskType) {
		t.Fatal(err)
	}
	if _, err = OpenSite(t.Context(), db, "", "compact"); err == nil {
		t.Fatal("accepted empty submitter")
	}
}
