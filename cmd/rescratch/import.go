package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/server"
	"github.com/spf13/pflag"
)

var importDigest = regexp.MustCompile("^[0-9a-f]{64}$")

func importPublication(ctx context.Context, args []string, out io.Writer) error {
	flags := pflag.NewFlagSet("import", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	url := flags.String("git-url", archiveURL(), "")
	path := flags.String("publication", "", "")
	key := flags.String("publication-id", "", "")
	objects := flags.String("objects", "", "")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			_, err := io.WriteString(out, help)
			return err
		}
		return invalid(err.Error())
	}
	id, err := strconv.ParseInt(flags.Arg(0), 10, 64)
	if err != nil || id <= 0 || flags.NArg() != 1 || *key == "" || *path == "" {
		return invalid("import 需要作品 ID、--publication 和 --publication-id")
	}
	f, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer f.Close()
	const maxRequest = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(f, maxRequest+1))
	if err != nil {
		return err
	}
	if len(raw) > maxRequest {
		return invalid("发布请求超过 16 MiB")
	}
	var p archiveapi.Publication
	if err = json.Unmarshal(raw, &p); err != nil {
		return err
	}
	if p.Provenance != nil && p.Provenance.RunID != nil {
		return invalid("直接导入不能指定 Sync 轮次")
	}
	repo := archiveapi.RepositoryClient{BaseURL: *url, Token: os.Getenv("RESCRATCH_IMPORT_TOKEN"), Client: http.DefaultClient, MaxObjectBytes: 1 << 30}
	server.WarnInsecureHTTP("archive", *url)
	client := archiveapi.Client{Repository: repo}
	state, err := client.State(ctx, id)
	if err != nil {
		return err
	}
	if state.RepoID != p.RepoID {
		return invalid("发布请求中的 repoId 与作品不符")
	}
	if *objects != "" {
		root, err := os.OpenRoot(*objects)
		if err != nil {
			return err
		}
		defer root.Close()
		if err := repo.EnsureRepo(ctx, p.RepoID); err != nil {
			return err
		}
		upload := func(o *archiveapi.Object, md5 string) error {
			if o == nil {
				return nil
			}
			if !importDigest.MatchString(o.SHA256) || o.Size < 0 || o.Size > repo.MaxObjectBytes {
				return invalid("无效对象摘要或长度")
			}
			algorithm, digest := "sha256", o.SHA256
			if md5 != "" {
				algorithm, digest = "md5", md5
			}
			ref, ok, err := repo.Check(ctx, p.RepoID, algorithm, digest)
			if err != nil {
				return err
			}
			if ok && ref.SHA256 == o.SHA256 && ref.Size == o.Size {
				return nil
			}
			file, err := root.Open(o.SHA256)
			if err != nil {
				return err
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() || info.Size() != o.Size {
				return invalid("导入文件与发布清单不符")
			}
			return repo.Upload(ctx, p.RepoID, archiveapi.Object{SHA256: o.SHA256, Size: o.Size}, md5, file)
		}
		if p.Source != nil {
			if err := upload(&archiveapi.Object{SHA256: p.Source.SHA256, Size: p.Source.Size}, ""); err != nil {
				return err
			}
		}
		for _, a := range p.Assets {
			if a.Object == nil {
				continue
			}
			if len(a.MD5Ext) < 34 || a.MD5Ext[32] != '.' {
				return invalid("素材名缺少 MD5")
			}
			if err := upload(a.Object, a.MD5Ext[:32]); err != nil {
				return err
			}
		}
		for _, o := range []*archiveapi.Object{p.Thumbnail, p.RawMetadata} {
			if err := upload(o, ""); err != nil {
				return err
			}
		}
	}
	receipt, err := client.Publish(ctx, id, *key, raw)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(receipt)
}
