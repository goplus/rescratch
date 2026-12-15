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

type Comment struct {
	archiveapi.Comment
	AvatarAvailable bool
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

func avatarAvailable(id int64, profile json.RawMessage) bool {
	var p struct {
		Images struct {
			URL string `json:"90x90"`
		}
	}
	if id <= 0 || json.Unmarshal(profile, &p) != nil {
		return false
	}
	return validAvatarURL(p.Images.URL, id, 90)
}

func validAvatarURL(address string, id int64, size int) bool {
	u, err := url.Parse(address)
	return id > 0 && err == nil && u.Scheme == "https" && u.User == nil &&
		(u.Host == "cdn2.scratch.mit.edu" || u.Host == "uploads.scratch.mit.edu") &&
		u.EscapedPath() == fmt.Sprintf("/get_image/user/%d_%dx%d.png", id, size, size)
}

func (s Scratch) Avatar(ctx context.Context, key RequestKey, userID int64, size int) ([]byte, error) {
	if userID <= 0 || (size != 60 && size != 90) {
		return nil, errors.New("invalid Scratch avatar user ID")
	}
	// 只按已校验的作者 ID 构造直连地址，不转发上游查询参数或跟随 CDN 跳转。
	path := fmt.Sprintf("/get_image/user/%d_%dx%d.png", userID, size, size)
	address := "https://uploads.scratch.mit.edu" + path
	// 离线样本可能保留原始 CDN 地址，头像也必须走本地样本服务。
	if s.Endpoints.ProjectHost != "" && s.Endpoints.ProjectHost != "projects.scratch.mit.edu" {
		base, err := url.Parse(s.Endpoints.Metadata)
		if err != nil {
			return nil, errors.New("invalid Scratch fixture")
		}
		address = base.JoinPath("..", path).String()
	}
	s.MaxBytes = min(s.MaxBytes, scratch.MaxAvatarBytes)
	out, err := s.Get(ctx, key, archiveapi.EndpointAvatar, fmt.Sprintf("user:%d", userID), address, func(raw []byte) Verdict {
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
	ID         int64
	ParentID   int64 `json:"parent_id"`
	Content    string
	Created    string `json:"datetime_created"`
	Visibility string
	Author     struct {
		ID       int64
		Username string
		Image    json.RawMessage
	}
}

const CommentPageSize = 40

func (s Scratch) Comments(ctx context.Context, key RequestKey, username string, offset int) ([]Comment, error) {
	base, err := s.userURL(username)
	if err != nil {
		return nil, err
	}
	if offset != 0 && offset != CommentPageSize {
		return nil, errors.New("invalid comment offset")
	}
	address := fmt.Sprintf("%s/projects/%d/comments?limit=%d&offset=%d", base, key.Project, CommentPageSize, offset)
	// 每轮最多两次评论列表请求，失败留给下轮，不走通用重试。
	s.Attempts = 1
	var page []Comment
	out, err := s.Get(ctx, key, archiveapi.EndpointComments, "project:"+strconv.FormatInt(key.Project, 10), address, func(raw []byte) Verdict {
		var wire []publicComment
		if json.Unmarshal(raw, &wire) != nil || wire == nil || len(wire) > CommentPageSize {
			return VerdictInvalidMetadata
		}
		page = make([]Comment, len(wire))
		for i, c := range wire {
			// 保留页长度供 offset 推进，隐藏内容只送空记录给 Archive 计入跳过数。
			if c.Visibility != "visible" || c.ParentID != 0 {
				continue
			}
			created, _ := time.Parse(time.RFC3339Nano, c.Created)
			var image string
			_ = json.Unmarshal(c.Author.Image, &image)
			page[i] = Comment{Comment: archiveapi.Comment{CommentID: c.ID,
				UserID: c.Author.ID, Username: c.Author.Username, CreatedAt: created, Content: c.Content,
			}, AvatarAvailable: validAvatarURL(image, c.Author.ID, 60)}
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
