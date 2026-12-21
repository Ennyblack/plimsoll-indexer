package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)


// retentionStore is the storage surface the retention job needs.
type retentionStore interface {
	Prune(ctx context.Context, cutoff time.Time) (store.PruneResult, error)
	Vacuum(ctx context.Context, tables ...string) error
}

// Retention deletes history older than Days and reclaims the space. It runs
// nightly on the same ticker pattern as the other jobs.
type Retention struct {
	Store retentionStore
	// Days is the retention window. Zero means keep everything forever.
	Days int
	Log  *slog.Logger
	Now  func() time.Time
}
// RetentionWorker runs data retention pruning periodically.
type RetentionWorker struct {
	Store         *store.Store
	RetentionDays int
	Log           *slog.Logger
	}

// Run executes the retention cleanup job once.
func (w *RetentionWorker) Run(ctx context.Context) error {
	if w.RetentionDays <= 0 {
		return nil
	}
	w.Log.Info("running data retention check", "retention_days", w.RetentionDays)
	count, err := w.Store.ArchiveOldReports(ctx, w.RetentionDays)
	if err != nil {
		return fmt.Errorf("retention worker: %w", err)
	}
	if count > 0 {
		w.Log.Info("archived old records", "rows_deleted", count)
	}
	return nil
	return nil
}
