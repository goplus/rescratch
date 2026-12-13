package archivehttp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/goplus/rescratch/internal/archive"
)

const CatalogPrefix = "/internal/v1/catalog/projects/"

func NewHandler(service projectService, objects objectService, token, importToken string, repos []string) (http.Handler, error) {
	return NewHandlerWithReader(service, objects, token, importToken, "", repos)
}

func NewHandlerWithReader(service projectService, objects objectService, token, importToken, readToken string, repos []string) (http.Handler, error) {
	return NewHandlerWithPartners(service, objects, token, importToken, readToken, repos, nil, "", false, false)
}

func NewHandlerWithPartners(service projectService, objects objectService, token, importToken, readToken string, repos []string, partners PartnerStore, admin string, selfService, publicBrowse bool) (http.Handler, error) {
	if err := validateToken("archive.publisher_token_env", token); err != nil {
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
		if err := validateToken("archive.importer_token_env", importToken); err != nil {
			return nil, err
		}
		credentials[importer] = importToken
	}
	if readToken != "" {
		if readToken == token || readToken == importToken {
			return nil, fmt.Errorf("%w: reader and publisher tokens must differ", archive.ErrInvalidArgument)
		}
		if err := validateToken("archive.reader_token_env", readToken); err != nil {
			return nil, err
		}
		credentials["reader"] = readToken
	}
	access := NewAccess(credentials, repos, func(r *http.Request, caller string) string {
		if caller == "reader" && r.Method != http.MethodGet && r.Method != http.MethodHead {
			return "reader credentials only permit reads"
		}
		if caller == importer && r.PathValue("operationId") != "" {
			return "use a catalog publication to commit imported projects"
		}
		return ""
	}).WithNumberedRepositories("sync", archive.ProjectRepoPrefix).WithNumberedRepositories("reader", archive.ProjectRepoPrefix)
	h := catalogHTTP{service: service, access: access}
	mux := http.NewServeMux()
	storage := &storageHTTP{objects: objects, access: access, partners: partners, selfService: selfService, idleTimeout: objectIdleTimeout, jsonTimeout: jsonRequestTimeout}
	mux.Handle(InternalPrefix, storage.routes())
	if admin != "" {
		if partners == nil || admin == token || admin == readToken || admin == importToken || validateToken("RESCRATCH_PARTNER_ADMIN_TOKEN", admin) != nil {
			return nil, fmt.Errorf("%w: invalid partner administration configuration", archive.ErrInvalidArgument)
		}
		storage.registerPartnerAdmin(mux, admin)
	}
	if (selfService || publicBrowse) && partners == nil {
		return nil, archive.ErrInvalidArgument
	}
	if selfService {
		storage.registerApps(mux)
		storage.registerBrowse(mux, true)
	}
	if publicBrowse {
		storage.registerBrowse(mux, false)
	}
	if admin != "" || selfService {
		storage.registerPartners(mux)
	}
	const project = CatalogPrefix + "{projectId}"
	mux.HandleFunc("GET "+project+"/sync-state", h.handle(h.state))
	mux.HandleFunc("PUT "+project+"/publications/{publicationId}", h.handle(h.publication))
	mux.HandleFunc("GET "+project+"/publications/{publicationId}", h.handle(h.publication))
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
			return fmt.Errorf("%w: invalid repository ID %q in archive.repositories", archive.ErrInvalidArgument, repoID)
		}
	}
	return nil
}

func NewStorageHandler(objects objectService, token string, repositories []string) (http.Handler, error) {
	if err := validateRepositories(repositories); err != nil {
		return nil, err
	}
	if err := validateToken("archive.publisher_token_env", token); err != nil {
		return nil, err
	}
	if len(repositories) == 0 {
		return nil, fmt.Errorf("%w: archive.repositories must list at least one repository ID", archive.ErrInvalidArgument)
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
	mux.HandleFunc("PUT "+repo, h.handleJSON(ArchiveOperation, repoCreate, h.create))
	mux.HandleFunc("POST "+repo+"/objects/check", h.handleJSON(ArchiveOperation, repoWrite, h.check))
	mux.HandleFunc("PUT "+repo+"/objects/{sha256}", h.handle(ArchiveOperation, repoWrite, h.upload))
	mux.HandleFunc("GET "+repo+"/objects/{sha256}", h.handle(ArchiveOperation, repoRead, h.object))
	mux.HandleFunc("GET "+repo+"/refs/heads/main", h.handleJSON(RepositoryOperation, repoRead, h.head))
	mux.HandleFunc("PUT "+repo+"/operations/{operationId}", h.handleJSON(RepositoryOperation, repoWrite, h.commit))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/files", h.handleJSON(RepositoryOperation, repoRead, h.files))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/file", h.handle(RepositoryOperation, repoRead, h.file))
	return mux
}

type storageHTTP struct {
	objects     objectService
	access      *Access
	partners    PartnerStore
	selfService bool
	idleTimeout time.Duration
	jsonTimeout time.Duration
}

type repositoryMode uint8

const (
	repoWrite repositoryMode = iota
	repoRead
	repoCreate
)

type repositoryEndpoint func(w http.ResponseWriter, r *http.Request, repoID, caller string) error

func (h *storageHTTP) handleJSON(operation Operation, mode repositoryMode, endpoint repositoryEndpoint) http.HandlerFunc {
	return h.handle(operation, mode, func(w http.ResponseWriter, r *http.Request, repoID, caller string) error {
		ctx, cancel := context.WithTimeout(r.Context(), h.jsonTimeout)
		defer cancel()
		return endpoint(w, r.WithContext(ctx), repoID, caller)
	})
}

func (h *storageHTTP) handle(operation Operation, mode repositoryMode, endpoint repositoryEndpoint) http.HandlerFunc {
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
		if h.partners != nil && mode != repoRead {
			// 旧名单不能给服务身份授予第三方仓库的写权限。
			err := h.partners.CheckOwner(r.Context(), "", repoID)
			if err != nil && !(mode == repoCreate && errors.Is(err, archive.ErrRepoAbsent)) {
				writeErr(w, err)
				return
			}
		}
		if err := endpoint(w, r, repoID, caller); err != nil {
			writeErr(w, err)
		}
	}
}
