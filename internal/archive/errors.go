package archive

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
)

var (
	ErrProjectAbsent       = errors.New("project not found")
	ErrObjectAbsent        = errors.New("object not found")
	ErrFileAbsent          = errors.New("file not found")
	ErrHashMismatch        = errors.New("object length or digest mismatch")
	ErrUnavailable         = errors.New("archived object unavailable")
	ErrObjectUnverified    = fmt.Errorf("archived object needs upload: %w", ErrUnavailable)
	ErrObjectSize          = errors.New("archived object size mismatch")
	ErrInvalidArgument     = errors.New("invalid storage argument")
	ErrRepoAbsent          = errors.New("repository not found")
	ErrCommitAbsent        = errors.New("commit not found")
	ErrObjectRequired      = errors.New("verified repository object required")
	ErrOperationMismatch   = errors.New("operation already used with a different request")
	ErrPublicationMismatch = errors.New("publication ID already has a different request")
	ErrPublicationAbsent   = errors.New("publication not found")
)

func IsUnavailable(err error) bool {
	var op *net.OpError
	return errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &op) && (op.Op == "dial" || errors.Is(op, syscall.ECONNRESET)) && !errors.Is(err, context.Canceled))
}
