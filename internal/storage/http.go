package storage

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/goplus/rescratch/model"
)

const InternalPrefix = "/internal/v1/repos/"

func ValidateHandlerConfig(token string, repositories []string) error {
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return fmt.Errorf("%w: RESCRATCH_STORAGE_TOKEN must be set and contain no whitespace", ErrInvalidArgument)
	}
	if len(repositories) == 0 {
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
	allowed := make(map[string]bool, len(repositories))
	for _, repoID := range repositories {
		allowed[repoID] = true
	}
	h := &storageHTTP{objects: objects, tokenDigest: sha256.Sum256([]byte(token)), allowed: allowed}
	mux := http.NewServeMux()
	const repo = InternalPrefix + "{repoId}"
	mux.HandleFunc("PUT "+repo, h.handle(h.create))
	mux.HandleFunc("POST "+repo+"/objects/check", h.handle(h.check))
	mux.HandleFunc("PUT "+repo+"/objects/{sha256}", h.handle(h.upload))
	mux.HandleFunc("GET "+repo+"/objects/{sha256}", h.handle(h.object))
	mux.HandleFunc("GET "+repo+"/refs/heads/main", h.handle(h.head))
	mux.HandleFunc("PUT "+repo+"/operations/{operationId}", h.handle(h.commit))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/files", h.handle(h.files))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/file", h.handle(h.file))
	return mux, nil
}

type storageHTTP struct {
	objects     *Objects
	tokenDigest [sha256.Size]byte
	allowed     map[string]bool
}

func (h *storageHTTP) handle(endpoint func(http.ResponseWriter, *http.Request, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requestID := uuid.NewString()
		w.Header().Set("X-Request-ID", requestID)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		digest := sha256.Sum256([]byte(token))
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare(h.tokenDigest[:], digest[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeStorageError(w, requestID, 401, "UNAUTHENTICATED", "invalid service credentials", nil)
			return
		}
		repoID := r.PathValue("repoId")
		if !identifierPattern.MatchString(repoID) {
			writeStorageError(w, requestID, 400, "INVALID_ARGUMENT", ErrInvalidArgument.Error(), nil)
			return
		}
		if !h.allowed[repoID] {
			writeStorageError(w, requestID, 403, "PERMISSION_DENIED", "repository access denied", nil)
			return
		}
		if err := endpoint(w, r, repoID); err != nil {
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
			writeStorageError(w, requestID, status, code, message, details)
		}
	}
}

func (h *storageHTTP) create(w http.ResponseWriter, r *http.Request, repoID string) error {
	if r.ContentLength != 0 {
		return ErrInvalidArgument
	}
	created, err := h.objects.snapshots.CreateRepository(r.Context(), repoID)
	if err != nil {
		return err
	}
	writeJSON(w, createdStatus(created), map[string]string{"repoId": repoID})
	return nil
}

func (h *storageHTTP) check(w http.ResponseWriter, r *http.Request, repoID string) error {
	var body struct {
		Objects []ObjectQuery `json:"objects"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		return err
	}
	result, err := h.objects.Check(r.Context(), repoID, body.Objects, func(origin string) bool { return h.allowed[origin] })
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, result)
	return nil
}

func (h *storageHTTP) upload(w http.ResponseWriter, r *http.Request, repoID string) error {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	md5Header := r.Header.Values("X-Content-MD5")
	if contentType != "application/octet-stream" || r.ContentLength < 0 ||
		(len(md5Header) != 0 && (len(md5Header) != 1 || !md5Pattern.MatchString(md5Header[0]))) {
		return ErrInvalidArgument
	}
	created, err := h.objects.Upload(r.Context(), repoID, r.PathValue("sha256"), r.Header.Get("X-Content-MD5"), r.ContentLength, r.Body)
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

func (h *storageHTTP) head(w http.ResponseWriter, r *http.Request, repoID string) error {
	head, err := h.objects.snapshots.MainHead(r.Context(), repoID)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]*string{"commitId": head})
	return nil
}

func (h *storageHTTP) commit(w http.ResponseWriter, r *http.Request, repoID string) error {
	var body struct {
		Mode           model.CommitMode `json:"mode"`
		ExpectedHead   json.RawMessage  `json:"expectedHead"`
		ParentCommitID json.RawMessage  `json:"parentCommitId"`
		Files          []struct {
			Path   string `json:"path"`
			SHA256 string `json:"sha256"`
			Size   *int64 `json:"size"`
		} `json:"files"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		return err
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
	request := SnapshotRequest{Mode: body.Mode}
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
	writeJSON(w, createdStatus(created), receipt)
	return nil
}

func (h *storageHTTP) files(w http.ResponseWriter, r *http.Request, repoID string) error {
	files, err := h.objects.snapshots.ListFiles(r.Context(), repoID, r.PathValue("commitId"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string][]model.RepositoryFile{"files": files})
	return nil
}

func (h *storageHTTP) file(w http.ResponseWriter, r *http.Request, repoID string) error {
	query := r.URL.Query()["path"]
	if len(query) != 1 {
		return ErrInvalidArgument
	}
	body, size, err := h.objects.OpenFile(r.Context(), repoID, r.PathValue("commitId"), query[0])
	return streamObject(w, body, size, err)
}

func (h *storageHTTP) object(w http.ResponseWriter, r *http.Request, repoID string) error {
	body, size, err := h.objects.OpenObject(r.Context(), repoID, r.PathValue("sha256"))
	return streamObject(w, body, size, err)
}

func streamObject(w http.ResponseWriter, body io.ReadCloser, size int64, err error) error {
	if err != nil {
		return err
	}
	defer body.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.CopyN(w, body, size); err != nil {
		// 响应头已发出，终止流，让客户端能识别不完整的响应。
		panic(http.ErrAbortHandler)
	}
	return nil
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if contentType != "application/json" {
		return ErrInvalidArgument
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil || !utf8.Valid(body) {
		return ErrInvalidArgument
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(target) != nil || decoder.Decode(new(any)) != io.EOF {
		return ErrInvalidArgument
	}
	return nil
}

func createdStatus(created bool) int {
	if created {
		return http.StatusCreated
	}
	return http.StatusOK
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeStorageError(w http.ResponseWriter, requestID string, status int, code, message string, details map[string]any) {
	writeJSON(w, status, struct {
		Code      string         `json:"code"`
		Message   string         `json:"message"`
		RequestID string         `json:"requestId"`
		Details   map[string]any `json:"details,omitempty"`
	}{code, message, requestID, details})
}
