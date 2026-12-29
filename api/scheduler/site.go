package schedulerapi

import (
	"errors"
	"strings"
)

const (
	GroupPath    = "/internal/v1/scheduler/groups"
	TasksPath    = "/internal/v1/scheduler/tasks"
	EventsPath   = "/internal/v1/scheduler/events"
	DefaultsPath = "/internal/v1/scheduler/usage-defaults"
)

var ErrCursorExpired = errors.New("scheduler event cursor expired")

func ValidSiteToken(token string) bool {
	return len(token) >= 16 && len(token) <= 4096 && !strings.ContainsAny(token, " \t\n\r")
}
