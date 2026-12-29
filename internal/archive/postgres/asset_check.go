package postgres

import (
	"context"
	"strings"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

// 同一查询复用单项的候选范围、权限过滤和优先级，按摘要分组。
// 后端校验在取得仓库锁之前进行，避免远程 I/O 延长持锁时间。
var batchMD5SQL = `SELECT q.digest,c.* FROM (SELECT DISTINCT unnest($1::text[]) digest) q
 CROSS JOIN LATERAL (` + strings.ReplaceAll(reuseMD5SQL, "$1", "q.digest") + `) c
 ORDER BY q.digest,(c.repo_id=$2) DESC,c.repo_id,c.sha256,c.blob_id`

type assetCandidate struct {
	indexedObject
	origin, sha string
}

func (s *Objects) checkAssets(ctx context.Context, repo string, queries []ObjectQuery, readable []string, numbered bool, pattern string) (ObjectCheck, error) {
	var digests []string
	for _, q := range queries {
		digests = append(digests, q.Digest)
	}
	db := s.snapshots.db
	rows, err := db.QueryContext(ctx, batchMD5SQL, pq.Array(digests), repo, pq.Array(readable), numbered, pattern)
	if err != nil {
		return ObjectCheck{}, err
	}
	defer rows.Close()
	candidates := map[string][]assetCandidate{}
	for rows.Next() {
		var digest string
		var c assetCandidate
		if err = rows.Scan(&digest, &c.origin, &c.sha, &c.id, &c.key, &c.size, &c.verifiedAt); err != nil {
			return ObjectCheck{}, err
		}
		candidates[digest] = append(candidates[digest], c)
	}
	if err = rows.Err(); err != nil {
		return ObjectCheck{}, err
	}
	var first []archive.ObjectCheckTarget
	for digest, list := range candidates {
		ambiguous := false
		for _, c := range list[1:] {
			if c.sha != list[0].sha {
				ambiguous = true
				break
			}
		}
		if ambiguous {
			delete(candidates, digest)
			continue
		}
		first = append(first, archive.ObjectCheckTarget{Key: list[0].key, Size: list[0].size})
	}
	checked, err := s.checkFirst(ctx, first)
	if err != nil {
		return ObjectCheck{}, err
	}
	hits := map[string]assetCandidate{}
	var hashes []string
	var ids []int64
	for digest, list := range candidates {
		for _, c := range list {
			var valid bool
			if cause, ok := checked[archive.ObjectCheckTarget{Key: c.key, Size: c.size}]; ok {
				valid = cause == nil
				if !valid {
					err = s.recordObjectFailure(ctx, c.indexedObject, cause)
				}
			} else {
				valid, err = s.checkIndexedObject(ctx, c.indexedObject)
			}
			if err != nil {
				return ObjectCheck{}, err
			}
			if !valid {
				continue
			}
			hits[digest] = c
			if c.origin != repo {
				hashes = append(hashes, c.sha)
				ids = append(ids, c.id)
			}
			break
		}
	}
	inserted := map[string]int64{}
	if len(ids) > 0 {
		rows, err := db.QueryContext(ctx, `WITH target AS MATERIALIZED (
    SELECT repo_id FROM mirror.repositories WHERE repo_id=$1 FOR KEY SHARE)
    INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id)
    SELECT repo_id,sha,id FROM target CROSS JOIN unnest($2::text[],$3::bigint[]) x(sha,id)
    ORDER BY sha,id ON CONFLICT(repo_id,sha256) DO NOTHING RETURNING sha256,blob_id`, repo, pq.Array(hashes), pq.Array(ids))
		if err != nil {
			return ObjectCheck{}, err
		}
		defer rows.Close()
		for rows.Next() {
			var sha string
			var id int64
			if err = rows.Scan(&sha, &id); err != nil {
				return ObjectCheck{}, err
			}
			inserted[sha] = id
		}
		if err = rows.Err(); err != nil {
			return ObjectCheck{}, err
		}
	}
	out := ObjectCheck{Available: []AvailableObject{}, Missing: []ObjectQuery{}}
	for _, q := range queries {
		c, ok := hits[q.Digest]
		if !ok {
			out.Missing = append(out.Missing, q)
			continue
		}
		if c.origin != repo && inserted[c.sha] != c.id {
			// 并发补传可能已绑定另一物理对象，按原单项逻辑核验实际映射。
			actual, err := s.reuse(ctx, repo, q, readable, numbered, pattern)
			if err != nil {
				return ObjectCheck{}, err
			}
			if actual == nil {
				out.Missing = append(out.Missing, q)
			} else {
				out.Available = append(out.Available, *actual)
			}
			continue
		}
		item := AvailableObject{ObjectQuery: q}
		item.SHA256, item.Size = c.sha, c.size
		out.Available = append(out.Available, item)
	}
	return out, nil
}

func (s *Objects) checkFirst(ctx context.Context, first []archive.ObjectCheckTarget) (map[archive.ObjectCheckTarget]error, error) {
	checked := map[archive.ObjectCheckTarget]error{}
	if backend, ok := s.backend.(archive.BatchChecker); ok && len(first) > 1 {
		errs, err := backend.CheckBatch(ctx, first)
		if err != nil {
			return nil, err
		}
		if len(errs) != len(first) {
			return nil, ErrUnavailable
		}
		for i, t := range first {
			checked[t] = errs[i]
		}
	}
	return checked, nil
}
