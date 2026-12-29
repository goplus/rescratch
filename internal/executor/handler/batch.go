package handler

import (
	"strings"

	contract "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
)

type batchPayload contract.BatchPayload

func (p batchPayload) kind() api.TaskType {
	if p.Batch[0].Archive != nil {
		return api.ProjectArchive
	}
	if p.Batch[0].Comments != nil {
		return api.CommentsPage
	}
	return api.AssetCollect
}

func (p batchPayload) Validate() error {
	if len(p.Batch) == 0 {
		return ErrInvalidPayload
	}
	kind := p.kind()
	if len(p.Batch) > map[api.TaskType]int{api.ProjectArchive: 512, api.CommentsPage: 2000, api.AssetCollect: 256}[kind] {
		return ErrInvalidPayload
	}
	keys := map[string]bool{}
	projects := map[contract.ProjectID]bool{}
	assets := map[contract.AssetMD5Ext]bool{}
	users := map[int64]bool{}
	for _, item := range p.Batch {
		if strings.TrimSpace(item.Key) == "" || keys[item.Key] {
			return ErrInvalidPayload
		}
		keys[item.Key] = true
		var id contract.ProjectID
		switch {
		case kind == api.ProjectArchive && item.Archive != nil && item.Asset == nil && item.Comments == nil:
			if err := ProjectArchivePayload(*item.Archive).Validate(); err != nil {
				return err
			}
			id = item.Archive.ProjectID
		case kind == api.CommentsPage && item.Comments != nil && item.Asset == nil && item.Archive == nil:
			if err := CommentsPagePayload(*item.Comments).Validate(); err != nil {
				return err
			}
			id = item.Comments.ProjectID
		case kind == api.AssetCollect && item.Asset != nil && item.Archive == nil && item.Comments == nil:
			if err := AssetCollectPayload(*item.Asset).Validate(); err != nil {
				return err
			}
			if a := item.Asset.Project; a != nil {
				if assets[a.AssetMD5Ext] || len(users) > 0 {
					return ErrInvalidPayload
				}
				assets[a.AssetMD5Ext] = true
			} else {
				u := item.Asset.Avatar.UserID
				if users[u] || len(assets) > 0 {
					return ErrInvalidPayload
				}
				users[u] = true
			}
			continue
		default:
			return ErrInvalidPayload
		}
		if projects[id] {
			return ErrInvalidPayload
		}
		projects[id] = true
	}
	return nil
}
