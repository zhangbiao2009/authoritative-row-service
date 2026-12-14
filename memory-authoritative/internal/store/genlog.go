package store

import (
	"context"
	"time"
)

const genLogBatch = 1000 // dedup records deleted per statement: small, so that no statement holds its locks long (5.1)

// RunGenLogCleaner deletes the dedup records older than GenLogRetention every GenLogCleanInterval, until
// ctx is cancelled or the Store stops (design.md 5.1). The caller starts it. A failed run is counted, and
// the next run tries again.
func (s *Store) RunGenLogCleaner(ctx context.Context) {
	ctx, done := s.withLife(ctx)
	defer done()
	tick := time.NewTicker(s.cfg.GenLogCleanInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			s.cleanGenLog(ctx)
		}
	}
}

// cleanGenLog runs one cleanup, genLogBatch records at a time until a batch comes back short. It relies on
// one assumption (5.1): no duplicate INSERT of a gen arrives later than GenLogRetention after the first.
func (s *Store) cleanGenLog(ctx context.Context) error {
	before := time.Now().Add(-s.cfg.GenLogRetention)
	for {
		cctx, cancel := s.dbCtx(ctx)
		n, err := s.db.CleanGenLog(cctx, before, genLogBatch, s.own.Epoch)
		cancel()
		if err != nil {
			s.m.genLogCleanErrors.Add(1)
			return err
		}
		s.m.genLogDeleted.Add(int64(n))
		if n < genLogBatch {
			s.m.genLogLastClean.Store(time.Now().UnixNano())
			return nil
		}
	}
}
