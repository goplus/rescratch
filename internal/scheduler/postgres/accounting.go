package postgres

import (
	"context"
	"database/sql"
	api "github.com/goplus/rescratch/api/scheduler"
)

func windowsDue(context.Context, *sql.Tx) (bool, error) { return false, nil }
func rollWindows(context.Context, *sql.Tx) error        { return nil }
func advanceWindows(context.Context, *sql.Tx) error     { return nil }
func (b *settlement) chargePools(context.Context, *sql.Tx, dispatchRecord, api.ResourceVector, api.ExecutionReport) error {
	return nil
}
