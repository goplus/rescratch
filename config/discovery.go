package config

import (
	"errors"
	"fmt"
	"math"

	d "github.com/goplus/rescratch/internal/discovery"
)

type DiscoveryConfig struct {
	Database  Database  `yaml:"database"`
	Discovery Discovery `yaml:"discovery"`
}

type Discovery struct {
	Enabled        *bool              `yaml:"enabled"`
	StartID        int64              `yaml:"start_id"`
	EndID          int64              `yaml:"end_id"`
	BatchSize      int64              `yaml:"batch_size"`
	TrackTaskTypes []string           `yaml:"track_task_types"`
	ColdStart      DiscoveryColdStart `yaml:"cold_start"`
}

type DiscoveryColdStart struct {
	Discovery float64 `yaml:"discovery"`
	Refresh   float64 `yaml:"refresh"`
	Rescan    float64 `yaml:"rescan"`
	Archive   float64 `yaml:"archive"`
	Comments  struct {
		InitialMean     float64 `yaml:"initial_mean"`
		IncrementalMean float64 `yaml:"incremental_mean"`
		SaveRate        float64 `yaml:"save_rate"`
	} `yaml:"comments"`
	Repair struct {
		Missing     float64 `yaml:"missing"`
		BadHash     float64 `yaml:"bad_hash"`
		Lost        float64 `yaml:"lost"`
		Timeout     float64 `yaml:"timeout"`
		ServerError float64 `yaml:"server_error"`
	} `yaml:"repair"`
}

func LoadDiscovery(path string) (DiscoveryConfig, error) {
	var cfg DiscoveryConfig
	cfg.Database = defaultDatabase("rescratch_discovery", "RESCRATCH_DISCOVERY_DATABASE_PASSWORD")
	c := &cfg.Discovery.ColdStart
	c.Discovery, c.Refresh, c.Rescan, c.Archive = .2, .2, .01, .8
	c.Comments.InitialMean, c.Comments.IncrementalMean, c.Comments.SaveRate = 10, 2, .9
	c.Repair.Missing, c.Repair.BadHash, c.Repair.Lost, c.Repair.Timeout, c.Repair.ServerError = .05, .5, .8, .7, .5
	if err := decode(path, &cfg); err != nil {
		return cfg, err
	}
	resolveDatabasePaths(path, &cfg.Database)
	return cfg, cfg.Validate()
}

func (c DiscoveryConfig) Validate() error {
	if err := c.Database.Validate(); err != nil {
		return err
	}
	p := c.Discovery
	if p.Enabled == nil {
		return errors.New("discovery.enabled is required")
	}
	if err := (d.IDRange{Low: d.ProjectID(p.StartID), High: d.ProjectID(p.EndID)}).Validate(); err != nil {
		return errors.New("invalid discovery.start_id or discovery.end_id")
	}
	if p.BatchSize < 1 || p.BatchSize > 1_000_000 {
		return errors.New("discovery.batch_size must be between 1 and 1000000")
	}
	seen := map[string]bool{}
	for _, task := range p.TrackTaskTypes {
		if seen[task] || (task != string(d.TaskMetadata) && task != string(d.TaskArchive) && task != string(d.TaskComments)) {
			return errors.New("invalid or duplicate discovery.track_task_types")
		}
		seen[task] = true
	}
	cold := p.ColdStart
	for _, v := range []struct {
		name       string
		value, max float64
	}{
		{"discovery", cold.Discovery, 1}, {"refresh", cold.Refresh, 1}, {"rescan", cold.Rescan, 1}, {"archive", cold.Archive, 1},
		{"comments.initial_mean", cold.Comments.InitialMean, 40}, {"comments.incremental_mean", cold.Comments.IncrementalMean, 40}, {"comments.save_rate", cold.Comments.SaveRate, 1},
		{"repair.missing", cold.Repair.Missing, 1}, {"repair.bad_hash", cold.Repair.BadHash, 1}, {"repair.lost", cold.Repair.Lost, 1}, {"repair.timeout", cold.Repair.Timeout, 1}, {"repair.server_error", cold.Repair.ServerError, 1},
	} {
		if math.IsNaN(v.value) || math.IsInf(v.value, 0) || v.value < 0 || v.value > v.max {
			return fmt.Errorf("invalid discovery.cold_start.%s", v.name)
		}
	}
	return nil
}
