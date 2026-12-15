package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
)

type Profile struct {
	Bio       *string
	AvatarURL string
}

type Comment struct {
	archiveapi.Comment
	ReplyCount *int
}

func (s Scratch) userURL(name string) (string, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return "", errors.New("invalid Scratch username")
	}
	base, err := url.Parse(s.Endpoints.Metadata)
	if err != nil {
		return "", errors.New("invalid Scratch endpoint")
	}
	return base.JoinPath("..", "users", name).String(), nil
}

func (s Scratch) Profile(ctx context.Context, key RequestKey, userID int64, username string) (Profile, error) {
	address, err := s.userURL(username)
	if err != nil {
		return Profile{}, err
	}
	var profile Profile
	out, err := s.Get(ctx, key, archiveapi.EndpointProfile, fmt.Sprintf("user:%d", userID), address, func(raw []byte) Verdict {
		var wire struct {
			ID      int64
			Profile *struct {
				Bio    *string
				Images map[string]string
			}
		}
		if json.Unmarshal(raw, &wire) != nil || userID <= 0 || wire.ID != userID || wire.Profile == nil {
			return VerdictInvalidMetadata
		}
		profile.Bio = wire.Profile.Bio
		image := wire.Profile.Images["90x90"]
		if u, err := url.Parse(image); err == nil && u.Scheme == "https" && u.User == nil &&
			(u.Host == "cdn2.scratch.mit.edu" || u.Host == "uploads.scratch.mit.edu") &&
			u.Path == fmt.Sprintf("/get_image/user/%d_90x90.png", userID) {
			// CDN 返回 302，直接访问校验过的图片路径，避免绕过逐次限速和审计。
			profile.AvatarURL = "https://uploads.scratch.mit.edu" + u.Path
		}
		return VerdictOK
	})
	if err != nil {
		return Profile{}, err
	}
	if !out.OK() {
		return Profile{}, &Failure{Code: out.errorCode()}
	}
	return profile, nil
}

func (s Scratch) Avatar(ctx context.Context, key RequestKey, address string) ([]byte, error) {
	// 资料中的图片地址来自上游，不能用它访问任意主机或跟随跳转。
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Host != "uploads.scratch.mit.edu" || !strings.HasPrefix(u.Path, "/get_image/user/") {
		return nil, errors.New("invalid Scratch avatar URL")
	}
	// 离线样本可能保留原始 CDN 地址，头像也必须走本地样本服务。
	if s.Endpoints.ProjectHost != "" && s.Endpoints.ProjectHost != "projects.scratch.mit.edu" {
		base, err := url.Parse(s.Endpoints.Metadata)
		if err != nil {
			return nil, errors.New("invalid Scratch fixture")
		}
		address = base.JoinPath("..", u.Path).String()
	}
	s.MaxBytes = min(s.MaxBytes, scratch.MaxAvatarBytes)
	out, err := s.Get(ctx, key, archiveapi.EndpointAvatar, fmt.Sprintf("project:%d", key.Project), address, func(raw []byte) Verdict {
		if !scratch.ValidAvatar(raw) {
			return VerdictInvalidFormat
		}
		return VerdictOK
	})
	if err != nil {
		return nil, err
	}
	if !out.OK() {
		return nil, &Failure{Code: out.errorCode()}
	}
	return out.Body, nil
}

type publicComment struct {
	ID          int64
	ParentID    int64 `json:"parent_id"`
	CommenteeID int64 `json:"commentee_id"`
	Content     string
	Created     string `json:"datetime_created"`
	Visibility  string
	Author      struct {
		ID       int64
		Username string
	}
	ReplyCount *int `json:"reply_count"`
}

func (s Scratch) Comments(ctx context.Context, key RequestKey, username string, parentID int64, offset int) ([]Comment, error) {
	base, err := s.userURL(username)
	if err != nil {
		return nil, err
	}
	address := fmt.Sprintf("%s/projects/%d/comments", base, key.Project)
	endpoint, limit := archiveapi.EndpointComments, 20
	if parentID != 0 {
		endpoint, limit = archiveapi.EndpointReplies, 25
		address += fmt.Sprintf("/%d/replies", parentID)
	}
	address += fmt.Sprintf("?limit=%d&offset=%d", limit, offset)
	var page []Comment
	out, err := s.Get(ctx, key, endpoint, "project:"+strconv.FormatInt(key.Project, 10), address, func(raw []byte) Verdict {
		var wire []publicComment
		if json.Unmarshal(raw, &wire) != nil || wire == nil || len(wire) > limit {
			return VerdictInvalidMetadata
		}
		page = make([]Comment, len(wire))
		for i, c := range wire {
			// 保留页长度供 offset 推进，隐藏内容只送空记录给 Archive 计入跳过数。
			if c.Visibility != "visible" || c.ParentID != parentID {
				page[i].ParentID = parentID
				continue
			}
			created, _ := time.Parse(time.RFC3339Nano, c.Created)
			page[i] = Comment{Comment: archiveapi.Comment{
				CommentID: c.ID, ParentID: c.ParentID, ReplyToUserID: c.CommenteeID,
				UserID: c.Author.ID, Username: c.Author.Username, CreatedAt: created, Content: c.Content,
			}, ReplyCount: c.ReplyCount}
		}
		return VerdictOK
	})
	if err != nil {
		return nil, err
	}
	if !out.OK() {
		return nil, &Failure{Code: out.errorCode()}
	}
	return page, nil
}
