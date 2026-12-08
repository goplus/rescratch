// Package archiveerr describes archive failures independently of their transport.
package archiveerr

import (
	"context"
	"errors"
	"net"
)

// Kind is matched with errors.Is, including when a failure is wrapped.
type Kind string

const (
	Transient      Kind = "temporary archive failure"
	Authentication Kind = "archive credentials not accepted"
	Permission     Kind = "archive access denied"
	// Conflict means the fixed publication was definitively rejected.
	// Its code distinguishes missing objects, invalid arguments and stale heads.
	Conflict Kind = "publication rejected"
)

func (k Kind) Error() string { return string(k) }

// Error preserves the service's diagnostic code and the original client error.
type Error struct {
	Kind          Kind
	Code          string
	Cause         error
	RepairObjects bool // The service requested missing objects before replaying this publication.
}

func (e *Error) Error() string {
	if e.Cause != nil {
		return e.Cause.Error()
	}
	if e.Code != "" {
		return e.Code
	}
	return e.Kind.Error()
}

func (e *Error) Is(target error) bool { return target == e.Kind }
func (e *Error) Unwrap() error        { return e.Cause }

func NeedsObjects(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Kind == Conflict && e.RepairObjects
}

func Code(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// IsUnavailable identifies a known dependency failure, including a failed outbound connection.
func IsUnavailable(err error) bool {
	if errors.Is(err, Transient) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial" && !errors.Is(err, context.Canceled)
}
