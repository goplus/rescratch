package collection

import (
	"context"
	"errors"

	"github.com/goplus/rescratch/model"
)

func (c Collector) repairSnapshot(ctx context.Context, plan model.SyncCommitPlan, files []model.RepositoryFile, source File) error {
	key := requestKey{plan.RunID, plan.ProjectID}
	var metadata *CheckedScratchMetadata
	for _, file := range files {
		want := Object{SHA256: file.SHA256, Size: file.Size}
		archived, found, err := c.Archive.Check(ctx, plan.RepoID, "sha256", want.SHA256)
		if err != nil {
			return err
		}
		if found && archived == want {
			continue
		}
		if metadata == nil {
			metadata, _, err = c.Scratch.metadata(ctx, key)
			if err != nil {
				return err
			}
			if metadata == nil {
				return errors.New("project is no longer confirmed public")
			}
		}
		switch {
		case file.Path == source.Path && want == source.Object:
			data, _, _, err := c.source(ctx, key, metadata, ProjectState{}, &Result{})
			if err != nil {
				return err
			}
			if objectOf(data) != want {
				return errors.New("original source bytes are unavailable")
			}
			if err := c.Archive.Put(ctx, plan.RepoID, want, "", data); err != nil {
				return err
			}
		case assetName.MatchString(file.Path):
			object, _, err := c.asset(ctx, key, plan.RepoID, file.Path, &want)
			if err != nil {
				return err
			}
			if object != want {
				return errors.New("original asset bytes are unavailable")
			}
		default:
			return errors.New("unknown file in Scratch snapshot")
		}
	}
	return nil
}
