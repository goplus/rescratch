package postgres

import (
	"context"
	"errors"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

// RegisterScanRanges 用独立游标分割新范围，不改动存量区间。
func (s *Store) RegisterScanRanges(ctx context.Context, b d.IDRange) error {
	return s.registerRange(ctx, b, true)
}

// ScheduleRescans 仅安排已经遍历完成的区间。按区间标识分散首轮复扫。
func (s *Store) ScheduleRescans(ctx context.Context, now time.Time, period time.Duration) error {
	if period < time.Second {
		return errors.New("invalid rescan interval")
	}
	_, err := s.DB.ExecContext(ctx, `UPDATE discovery.scan_ranges SET next_scan_at=$1::timestamptz+
 ($2::double precision * CASE WHEN scan_round=1 THEN
 (1+mod(abs(hashint8(range_id)::bigint),1000000))/1000000.0 ELSE 1 END)*interval '1 second'
 WHERE next_id<low_id AND next_scan_at IS NULL`, now, period.Seconds())
	return err
}
