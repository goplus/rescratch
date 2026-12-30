package archivehttp

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

const CatalogPrefix = "/internal/v1/catalog/projects/"

func NewHandler(service projectService, objects objectService, token, importToken string, repos []string) (http.Handler, error) {
	return NewHandlerWithReader(service, objects, token, importToken, "", repos)
}

func NewHandlerWithReader(service projectService, objects objectService, token, importToken, readToken string, repos []string) (http.Handler, error) {
	return newCatalogHandler(service, objects, token, importToken, readToken, repos, nil)
}

type workCatalog interface {
	projectService
	LatestMetadata(context.Context, int64) (archiveapi.WorkMetadata, error)
}

func NewArchive(service workCatalog, objects objectService, db WorkStore, store WorkObjects, token, reader string) (http.Handler, error) {
	works, err := NewWorks(db, store, token, reader)
	if err != nil {
		return nil, err
	}
	return newCatalogHandler(service, objects, token, "", reader, nil, &workRoutes{works, service})
}

type workRoutes struct {
	http.Handler
	catalog workCatalog
}

func newCatalogHandler(service projectService, objects objectService, token, importToken, readToken string, repos []string, works *workRoutes) (http.Handler, error) {
	if err := validateToken("auth.publisher_token_env", token); err != nil {
		return nil, err
	}
	if err := validateRepositories(repos); err != nil {
		return nil, err
	}
	const importer = "scratch-import"
	credentials := map[string]string{"sync": token}
	if importToken != "" {
		if token == importToken {
			return nil, fmt.Errorf("%w: publisher tokens must differ", archive.ErrInvalidArgument)
		}
		if err := validateToken("auth.importer_token_env", importToken); err != nil {
			return nil, err
		}
		credentials[importer] = importToken
	}
	if readToken != "" {
		if readToken == token || readToken == importToken {
			return nil, fmt.Errorf("%w: reader and publisher tokens must differ", archive.ErrInvalidArgument)
		}
		if err := validateToken("auth.reader_token_env", readToken); err != nil {
			return nil, err
		}
		credentials["reader"] = readToken
	}
	access := NewAccess(credentials, repos, func(r *http.Request, caller string) string {
		batchRead := r.Method == http.MethodPost && (r.URL.Path == "/internal/v1/catalog/metrics/batch-read" || r.URL.Path == archiveapi.CurrentVersionsPath)
		if caller == "reader" && r.Method != http.MethodGet && r.Method != http.MethodHead && !batchRead {
			return "reader credentials only permit reads"
		}
		if caller == importer && r.PathValue("operationId") != "" {
			return "use a catalog publication to commit imported projects"
		}
		return ""
	}).WithNumberedRepositories("sync", archive.ProjectRepoPrefix).WithNumberedRepositories("reader", archive.ProjectRepoPrefix)
	h := catalogHTTP{service: service, access: access, metadataOnly: works != nil}
	mux := http.NewServeMux()
	if works != nil {
		mux.HandleFunc("GET "+CatalogPrefix+"{projectId}/metadata", h.handle(10*time.Second, func(w http.ResponseWriter, r *http.Request, id int64, _ string) error {
			m, err := works.catalog.LatestMetadata(r.Context(), id)
			if err == nil {
				WriteJSON(w, 200, m)
			}
			return err
		}))
		mux.Handle(archiveapi.WorksPath, works)
		mux.Handle(archiveapi.CurrentVersionsPath, works)
		files := &storageHTTP{objects: objects, access: access, idleTimeout: objectIdleTimeout, jsonTimeout: jsonRequestTimeout}
		const repo = InternalPrefix + "{repoId}"
		mux.HandleFunc("GET "+repo+"/objects/{sha256}", files.handle(ArchiveOperation, files.object))
	} else {
		mux.Handle(InternalPrefix, NewRepositoryHandler(objects, access))
		mux.HandleFunc("POST "+archiveapi.CurrentVersionsPath, h.currentVersions)
	}
	const catalogTimeout = 10 * time.Second

	const project = CatalogPrefix + "{projectId}"
	const metrics = "/internal/v1/catalog/metrics/batch-read"
	mux.HandleFunc("POST "+metrics, func(w http.ResponseWriter, r *http.Request) {
		caller := access.Authenticate(w, r)
		if caller == "" {
			return
		}
		if caller != "reader" && caller != "sync" {
			Error(w, http.StatusForbidden, "PERMISSION_DENIED", "reader credentials required", nil)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		var in archiveapi.MetricsBatchReadRequest
		if !ReadJSON(w, r, &in) {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		result, err := service.ReadMetrics(ctx, archive.MetricsBatchReadRequest{ProjectIDs: in.ProjectIDs, From: in.From, To: in.To, Fields: in.Fields, Limit: in.Limit, Cursor: in.Cursor})
		if err != nil {
			writeErr(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, result)
	})
	// 作者请求可能包含头像上传，给服务端 30 秒写入期限留出响应时间。
	mux.HandleFunc("PUT "+project+"/author", h.handle(25*time.Second, h.author))
	mux.HandleFunc("POST "+project+"/comments", h.handle(catalogTimeout, h.comments))
	if works == nil {
		const asset = project + "/versions/{versionId}/assets/{assetName}"
		mux.HandleFunc("GET "+asset, h.handle(catalogTimeout, h.asset))
		mux.HandleFunc("PUT "+asset, h.handle(catalogTimeout, h.asset))
	}
	mux.HandleFunc("GET "+project+"/sync-state", h.handle(catalogTimeout, h.state))
	mux.HandleFunc("PUT "+project+"/publications/{publicationId}", h.handle(catalogTimeout, h.publication))
	mux.HandleFunc("GET "+project+"/publications/{publicationId}", h.handle(catalogTimeout, h.publication))
	return mux, nil
}

const InternalPrefix = "/internal/v1/repos/"

const objectIdleTimeout = 30 * time.Second
const jsonRequestTimeout = 10 * time.Second

func validateToken(field, token string) error {
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return fmt.Errorf("%w: token configured by %s must be set and contain no whitespace", archive.ErrInvalidArgument, field)
	}
	return nil
}

func validateRepositories(repositories []string) error {
	for _, repoID := range repositories {
		if !archive.ValidIdentifier(repoID) {
			return fmt.Errorf("%w: invalid repository ID %q in repositories", archive.ErrInvalidArgument, repoID)
		}
	}
	return nil
}

func NewStorageHandler(objects objectService, token string, repositories []string) (http.Handler, error) {
	if err := validateRepositories(repositories); err != nil {
		return nil, err
	}
	if err := validateToken("auth.publisher_token_env", token); err != nil {
		return nil, err
	}
	if len(repositories) == 0 {
		return nil, fmt.Errorf("%w: repositories must list at least one repository ID", archive.ErrInvalidArgument)
	}
	access := NewAccess(map[string]string{"repository": token}, repositories, nil)
	return NewRepositoryHandler(objects, access), nil
}

// NewRepositoryHandler 使用调用方提供的权限处理通用仓库操作。
func NewRepositoryHandler(objects objectService, access *Access) http.Handler {
	h := &storageHTTP{objects: objects, access: access, idleTimeout: objectIdleTimeout, jsonTimeout: jsonRequestTimeout}
	return h.routes()
}

func (h *storageHTTP) routes() http.Handler {
	mux := http.NewServeMux()
	const repo = InternalPrefix + "{repoId}"
	mux.HandleFunc("POST "+InternalPrefix+"uploads/prepare", h.multiRepo(h.prepare))
	mux.HandleFunc("POST "+InternalPrefix+"uploads/complete", h.multiRepo(h.complete))
	mux.HandleFunc("PUT "+repo, h.handleJSON(ArchiveOperation, h.create))
	mux.HandleFunc("POST "+repo+"/objects/prepare", h.handle(ArchiveOperation, h.prepare))
	mux.HandleFunc("POST "+repo+"/objects/complete", h.handle(ArchiveOperation, h.complete))
	mux.HandleFunc("POST "+repo+"/objects/check", h.handleJSON(ArchiveOperation, h.check))
	mux.HandleFunc("PUT "+repo+"/objects/{sha256}", h.handle(ArchiveOperation, h.upload))
	mux.HandleFunc("GET "+repo+"/objects/{sha256}", h.handle(ArchiveOperation, h.object))
	mux.HandleFunc("GET "+repo+"/refs/heads/main", h.handleJSON(RepositoryOperation, h.head))
	mux.HandleFunc("PUT "+repo+"/operations/{operationId}", h.handleJSON(RepositoryOperation, h.commit))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/files", h.handleJSON(RepositoryOperation, h.files))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/file", h.handle(RepositoryOperation, h.file))
	return mux
}

type storageHTTP struct {
	objects     objectService
	access      *Access
	idleTimeout time.Duration
	jsonTimeout time.Duration
}

type repositoryEndpoint func(w http.ResponseWriter, r *http.Request, repoID, caller string) error

func (h *storageHTTP) handleJSON(operation Operation, endpoint repositoryEndpoint) http.HandlerFunc {
	return h.handle(operation, func(w http.ResponseWriter, r *http.Request, repoID, caller string) error {
		ctx, cancel := context.WithTimeout(r.Context(), h.jsonTimeout)
		defer cancel()
		return endpoint(w, r.WithContext(ctx), repoID, caller)
	})
}

func (h *storageHTTP) handle(operation Operation, endpoint repositoryEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := h.access.Authenticate(w, r)
		if caller == "" {
			return
		}
		repoID := r.PathValue("repoId")
		if !archive.ValidIdentifier(repoID) {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		if !h.access.Allow(w, r, repoID, caller, operation) {
			return
		}
		if err := endpoint(w, r, repoID, caller); err != nil {
			writeErr(w, err)
		}
	}
}
