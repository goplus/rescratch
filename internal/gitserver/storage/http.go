package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goplus/rescratch/api/repository"
	"github.com/goplus/rescratch/internal/gitserver/repohttp"
	"github.com/goplus/rescratch/model"
)

const InternalPrefix = "/internal/v1/repos/"

const objectIdleTimeout = 30 * time.Second
const jsonRequestTimeout = 10 * time.Second

func ValidateHandlerConfig(token string, repositories []string) error {
	return ValidateAccessConfig(token, repositories, false)
}

// ValidateAccessConfig 允许另有仓库范围授权的调用方省略逐仓清单。
func ValidateAccessConfig(token string, repositories []string, hasRepositoryScope bool) error {
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return fmt.Errorf("%w: RESCRATCH_STORAGE_TOKEN must be set and contain no whitespace", ErrInvalidArgument)
	}
	if len(repositories) == 0 && !hasRepositoryScope {
		return fmt.Errorf("%w: -storage-repos must list at least one repository ID", ErrInvalidArgument)
	}
	for _, repoID := range repositories {
		if !identifierPattern.MatchString(repoID) {
			return fmt.Errorf("%w: invalid repository ID %q in -storage-repos", ErrInvalidArgument, repoID)
		}
	}
	return nil
}

func NewHandler(objects *Objects, token string, repositories []string) (http.Handler, error) {
	if err := ValidateHandlerConfig(token, repositories); err != nil {
		return nil, err
	}
	access := repohttp.NewAccess(map[string]string{"repository": token}, repositories, nil)
	return NewRepositoryHandler(objects, access), nil
}

// NewRepositoryHandler 使用调用方提供的权限处理通用仓库操作。
func NewRepositoryHandler(objects *Objects, access *repohttp.Access) http.Handler {
	h := &storageHTTP{objects: objects, access: access, idleTimeout: objectIdleTimeout, jsonTimeout: jsonRequestTimeout}
	return h.routes()
}

func (h *storageHTTP) routes() http.Handler {
	mux := http.NewServeMux()
	const repo = InternalPrefix + "{repoId}"
	mux.HandleFunc("PUT "+repo, h.handleJSON(repohttp.ArchiveOperation, h.create))
	mux.HandleFunc("POST "+repo+"/objects/check", h.handleJSON(repohttp.ArchiveOperation, h.check))
	mux.HandleFunc("PUT "+repo+"/objects/{sha256}", h.handle(repohttp.ArchiveOperation, h.upload))
	mux.HandleFunc("GET "+repo+"/objects/{sha256}", h.handle(repohttp.ArchiveOperation, h.object))
	mux.HandleFunc("GET "+repo+"/refs/heads/main", h.handleJSON(repohttp.RepositoryOperation, h.head))
	mux.HandleFunc("PUT "+repo+"/operations/{operationId}", h.handleJSON(repohttp.RepositoryOperation, h.commit))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/files", h.handleJSON(repohttp.RepositoryOperation, h.files))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/file", h.handle(repohttp.RepositoryOperation, h.file))
	return mux
}

type storageHTTP struct {
	objects     *Objects
	access      *repohttp.Access
	idleTimeout time.Duration
	jsonTimeout time.Duration
}

type repositoryEndpoint func(w http.ResponseWriter, r *http.Request, repoID, caller string) error

func (h *storageHTTP) handleJSON(operation repohttp.Operation, endpoint repositoryEndpoint) http.HandlerFunc {
	return h.handle(operation, func(w http.ResponseWriter, r *http.Request, repoID, caller string) error {
		ctx, cancel := context.WithTimeout(r.Context(), h.jsonTimeout)
		defer cancel()
		return endpoint(w, r.WithContext(ctx), repoID, caller)
	})
}

func (h *storageHTTP) handle(operation repohttp.Operation, endpoint repositoryEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := h.access.Authenticate(w, r)
		if caller == "" {
			return
		}
		repoID := r.PathValue("repoId")
		if !identifierPattern.MatchString(repoID) {
			WriteHTTPError(w, ErrInvalidArgument)
			return
		}
		if !h.access.Allow(w, r, repoID, caller, operation) {
			return
		}
		if err := endpoint(w, r, repoID, caller); err != nil {
			WriteHTTPError(w, err)
		}
	}
}

// WriteHTTPError 将仓库操作错误映射为私有接口约定的状态码和错误码。
func WriteHTTPError(w http.ResponseWriter, err error) {
	status, code, message := 503, "STORAGE_UNAVAILABLE", ErrUnavailable.Error()
	var conflict *RefConflict
	var details map[string]any
	switch {
	case errors.Is(err, ErrInvalidArgument):
		status, code, message = 400, "INVALID_ARGUMENT", ErrInvalidArgument.Error()
	case errors.Is(err, ErrHashMismatch):
		status, code, message = 400, "OBJECT_HASH_MISMATCH", ErrHashMismatch.Error()
	case errors.Is(err, ErrRepoNotFound):
		status, code, message = 404, "REPO_NOT_FOUND", ErrRepoNotFound.Error()
	case errors.Is(err, ErrObjectNotFound):
		status, code, message = 404, "OBJECT_NOT_FOUND", ErrObjectNotFound.Error()
	case errors.Is(err, ErrCommitNotFound):
		status, code, message = 404, "COMMIT_NOT_FOUND", ErrCommitNotFound.Error()
	case errors.Is(err, ErrFileNotFound):
		status, code, message = 404, "FILE_NOT_FOUND", ErrFileNotFound.Error()
	case errors.Is(err, ErrObjectRequired):
		status, code, message = 409, "OBJECT_REQUIRED", ErrObjectRequired.Error()
	case errors.Is(err, ErrOperationMismatch):
		status, code, message = 409, "OPERATION_MISMATCH", ErrOperationMismatch.Error()
	case errors.As(err, &conflict):
		status, code, message = 409, "REF_CONFLICT", conflict.Error()
		details = map[string]any{"currentHead": conflict.CurrentHead}
	}
	repohttp.Error(w, status, code, message, details)
}

func (h *storageHTTP) create(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	if r.ContentLength != 0 {
		return ErrInvalidArgument
	}
	created, err := h.objects.snapshots.CreateRepository(r.Context(), repoID)
	if err != nil {
		return err
	}
	repohttp.WriteJSON(w, repohttp.CreatedStatus(created), map[string]string{"repoId": repoID})
	return nil
}

func (h *storageHTTP) check(w http.ResponseWriter, r *http.Request, repoID, caller string) error {
	var body repository.ObjectCheckRequest
	if !repohttp.ReadJSON(w, r, &body) {
		return ErrInvalidArgument
	}
	result, err := h.objects.checkScoped(r.Context(), repoID, body.Objects, h.access.Repositories(), h.access.NumberedPrefix(caller))
	if err != nil {
		return err
	}
	repohttp.WriteJSON(w, http.StatusOK, result)
	return nil
}

func (h *storageHTTP) upload(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	md5Header := r.Header.Values("X-Content-MD5")
	if contentType != "application/octet-stream" || r.ContentLength < 0 ||
		(len(md5Header) != 0 && (len(md5Header) != 1 || !md5Pattern.MatchString(md5Header[0]))) {
		return ErrInvalidArgument
	}
	controller := http.NewResponseController(w)
	// 接收正文和存储后端写入可超过服务器默认响应时限，完成后再为回执设置期限。
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	body := &uploadReader{body: r.Body, controller: controller, timeout: h.idleTimeout}
	created, err := h.objects.Upload(r.Context(), repoID, r.PathValue("sha256"), r.Header.Get("X-Content-MD5"), r.ContentLength, body)
	if deadlineErr := controller.SetWriteDeadline(time.Now().Add(h.idleTimeout)); deadlineErr != nil && !errors.Is(deadlineErr, http.ErrNotSupported) {
		return deadlineErr
	}
	if err != nil {
		return err
	}
	status := http.StatusNoContent
	if created {
		status = http.StatusCreated
	}
	w.WriteHeader(status)
	return nil
}

type uploadReader struct {
	body       io.Reader
	controller *http.ResponseController
	timeout    time.Duration
}

func (r *uploadReader) Read(p []byte) (int, error) {
	if err := r.controller.SetReadDeadline(time.Now().Add(r.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	return r.body.Read(p)
}

func (h *storageHTTP) head(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	head, err := h.objects.snapshots.MainHead(r.Context(), repoID)
	if err != nil {
		return err
	}
	repohttp.WriteJSON(w, http.StatusOK, map[string]*string{"commitId": head})
	return nil
}

func (h *storageHTTP) commit(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	var body repository.CommitRequest
	if !repohttp.ReadJSON(w, r, &body) {
		return ErrInvalidArgument
	}
	var parentField json.RawMessage
	switch {
	case body.Mode == model.CommitModeMain && body.ParentCommitID == nil:
		parentField = body.ExpectedHead
	case body.Mode == model.CommitModeDetached && body.ExpectedHead == nil:
		parentField = body.ParentCommitID
	default:
		return ErrInvalidArgument
	}
	request := SnapshotRequest{Mode: body.Mode, Message: body.Message}
	if body.Files == nil || json.Unmarshal(parentField, &request.ParentCommitID) != nil {
		return ErrInvalidArgument
	}
	request.Files = make([]model.RepositoryFile, 0, len(body.Files))
	for _, file := range body.Files {
		if file.Size == nil {
			return ErrInvalidArgument
		}
		request.Files = append(request.Files, model.RepositoryFile{Path: file.Path, SHA256: file.SHA256, Size: *file.Size})
	}
	receipt, created, err := h.objects.snapshots.Commit(r.Context(), repoID, r.PathValue("operationId"), request)
	if err != nil {
		return err
	}
	repohttp.WriteJSON(w, repohttp.CreatedStatus(created), receipt)
	return nil
}

func (h *storageHTTP) files(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	files, err := h.objects.snapshots.ListFiles(r.Context(), repoID, r.PathValue("commitId"))
	if err != nil {
		return err
	}
	repohttp.WriteJSON(w, http.StatusOK, map[string][]model.RepositoryFile{"files": files})
	return nil
}

func (h *storageHTTP) file(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	query := r.URL.Query()["path"]
	if len(query) != 1 {
		return ErrInvalidArgument
	}
	return h.streamObject(w, r, func(ctx context.Context) (io.ReadCloser, int64, error) {
		return h.objects.OpenFile(ctx, repoID, r.PathValue("commitId"), query[0])
	})
}

func (h *storageHTTP) object(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	return h.streamObject(w, r, func(ctx context.Context) (io.ReadCloser, int64, error) {
		return h.objects.OpenObject(ctx, repoID, r.PathValue("sha256"))
	})
}

func (h *storageHTTP) streamObject(w http.ResponseWriter, r *http.Request, open func(context.Context) (io.ReadCloser, int64, error)) error {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	timer := time.AfterFunc(h.idleTimeout, cancel)
	defer timer.Stop()
	body, size, err := open(ctx)
	if err != nil {
		_ = controller.SetWriteDeadline(time.Now().Add(h.idleTimeout))
		return err
	}
	closeBody := sync.OnceFunc(func() { _ = body.Close() })
	defer closeBody()
	stopClose := context.AfterFunc(ctx, closeBody)
	defer stopClose()
	timer.Reset(h.idleTimeout)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	writer := &downloadWriter{w: w, controller: controller, timer: timer, timeout: h.idleTimeout}
	if _, err := io.CopyN(writer, body, size); err != nil {
		// 响应头已发出，终止流，让客户端能识别不完整的响应。
		panic(http.ErrAbortHandler)
	}
	return nil
}

type downloadWriter struct {
	w          http.ResponseWriter
	controller *http.ResponseController
	timer      *time.Timer
	timeout    time.Duration
}

func (w *downloadWriter) Write(p []byte) (int, error) {
	if err := w.controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	n, err := w.w.Write(p)
	if err == nil {
		err = w.controller.Flush()
		if errors.Is(err, http.ErrNotSupported) {
			err = nil
		}
	}
	if err == nil {
		w.timer.Reset(w.timeout)
	}
	return n, err
}
