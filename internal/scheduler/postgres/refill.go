package postgres

import (
	"context"
	"errors"
)

// RefillReady 按水位预调度任务。选择、资源预留和入队复用现有批量事务，
// Pull 请求只读取已经排好序的内存队列。
func (c *Core) RefillReady(ctx context.Context, lowWatermark, targetWatermark, batchSize, maxSize int) (int, error) {
	if lowWatermark < 0 || targetWatermark < lowWatermark || batchSize < 1 || maxSize < targetWatermark {
		return 0, errors.New("invalid ready queue watermarks")
	}
	depth := c.ready.Depth()
	if depth >= lowWatermark {
		return 0, nil
	}
	limit := min(targetWatermark-depth, min(batchSize, maxSize-depth))
	if limit <= 0 {
		return 0, nil
	}
	deliveries, err := c.ReserveReadyBatch(ctx, ReserveOptions{Limit: limit})
	if err != nil {
		return 0, err
	}
	return deliveries, nil
}
