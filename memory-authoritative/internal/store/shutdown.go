package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

var errShutdown = errors.New("shut down")

// Shutdown is the graceful shutdown of design.md 7.8, steps 2 to 4; step 1, refusing new requests, is the
// server's. RunFlusher must have returned, since Shutdown flushes itself: a shard has one flusher at a
// time. It waits for the creates and deletes in flight, flushes until nothing is dirty, and stops the
// Store.
//
// If ctx ends first, the updates still unflushed are lost: it logs how many rows and the oldest, stops
// the Store, and returns an error. Restarting does not help while the DB cannot be written (11.1). A Store
// that has already stopped returns why at once: a superseded one must not flush.
func (s *Store) Shutdown(ctx context.Context) error {
	if err := s.Err(); err != nil {
		return err
	}
	ctx, done := s.withLife(ctx) // a stop cancels the write in flight too
	defer done()
	settled := make(chan struct{})
	go func() {
		s.inflight.Wait()
		close(settled)
	}()
	select {
	case <-settled:
	case <-ctx.Done():
		return s.giveUp(ctx)
	}
	if err := s.Err(); err != nil {
		return err // stopped while waiting: no flush (7.8)
	}
	for {
		s.flushRound(ctx)
		if err := s.Err(); err != nil {
			return err // superseded while flushing
		}
		if s.dirtyCount.Load() == 0 && s.queuesEmpty() {
			s.stop(errShutdown, nil)
			return nil
		}
		select {
		case <-time.After(s.cfg.FlushInterval):
		case <-ctx.Done():
			return s.giveUp(ctx)
		}
	}
}

// flushRound runs one flush round over every shard, with the shards split over workers as in RunFlusher.
func (s *Store) flushRound(ctx context.Context) {
	w := min(flushWorkers, len(s.shards))
	var wg sync.WaitGroup
	for first := range w {
		wg.Go(func() {
			for i := first; i < len(s.shards); i += w {
				s.flushShard(ctx, s.shards[i])
			}
		})
	}
	wg.Wait()
}

// giveUp ends a shutdown whose deadline has passed, or that a stop ended.
func (s *Store) giveUp(ctx context.Context) error {
	if err := s.Err(); err != nil {
		return err
	}
	n := s.dirtyCount.Load()
	var age time.Duration
	if o := s.oldestDirty(); !o.IsZero() {
		age = time.Since(o)
	}
	slog.Warn("shutdown deadline passed: unflushed updates are lost", "table", s.schema.Table, "dirty rows", n, "oldest", age)
	s.stop(errShutdown, nil)
	return fmt.Errorf("shutdown: %d rows still dirty: %w", n, ctx.Err())
}

func (s *Store) queuesEmpty() bool {
	for _, sh := range s.shards {
		sh.qmu.Lock()
		n := len(sh.queue)
		sh.qmu.Unlock()
		if n != 0 {
			return false
		}
	}
	return true
}
