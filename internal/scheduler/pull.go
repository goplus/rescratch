package scheduler

import "errors"

var ErrPullIdempotencyReuse = errors.New("pull idempotency key reused with different request")
