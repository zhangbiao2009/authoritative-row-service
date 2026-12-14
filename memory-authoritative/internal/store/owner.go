package store

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"rowsvc/internal/db"
)

// TakeOver makes this instance the owner of the DB (design.md 7.8 steps 2 and 3). It runs once per
// service, before any Store loads anything (I15), and every table's Store gets the Ownership it returns.
//
// The order is the fix of holes 3 and 8. A statement of the previous owner that started before the bump
// committed has read the old epoch and passes the epoch check; only terminating its session stops it, and
// the fence terminates every session that started up to the cutoff read after the bump. A statement that
// starts after the bump changes nothing, whichever session it runs in (I16).
//
// ctx bounds all of it (StartupFenceTimeout, 11.4). An error means: refuse to start.
func TakeOver(ctx context.Context, d db.DB) (Ownership, error) {
	// TLA: Bump
	epoch, cutoff, err := d.BumpEpoch(ctx)
	if err != nil {
		return Ownership{}, fmt.Errorf("taking the owner epoch over: %w", err)
	}
	// TLA: FenceDrop
	start := time.Now()
	n, err := d.FenceBefore(ctx, cutoff)
	if err != nil {
		return Ownership{}, fmt.Errorf("terminating the previous process's sessions: %w", err)
	}
	wait := time.Since(start)
	now, timeline, err := d.Owner(ctx)
	if err != nil {
		return Ownership{}, fmt.Errorf("reading the owner epoch: %w", err)
	}
	if now != epoch {
		return Ownership{}, fmt.Errorf("%w: another instance took the epoch over during startup (%d, now %d)", db.ErrNotOwner, epoch, now)
	}
	return Ownership{Epoch: epoch, Timeline: timeline, Terminated: n, FenceWait: wait}, nil
}

// Done is closed when the Store has stopped: superseded, the DB on another timeline, or shut down. The
// server then closes its client connections and the process exits (7.8). Store operations do not check
// it themselves.
func (s *Store) Done() <-chan struct{} { return s.bgCtx.Done() }

// Err returns why the Store stopped, or nil while it runs.
func (s *Store) Err() error { return context.Cause(s.bgCtx) }

// stop stops the Store, without flushing: a superseded instance's writes would change nothing (7.8). If
// this call is the one that stops it, it adds 1 to count (if not nil) before Done is closed.
func (s *Store) stop(cause error, count *atomic.Int64) {
	if !s.stopped.CompareAndSwap(false, true) {
		return
	}
	if count != nil {
		count.Add(1)
	}
	slog.Error("store stopped", "table", s.schema.Table, "cause", cause)
	s.cancel(cause)
}

// withLife returns ctx, also cancelled when the Store stops.
func (s *Store) withLife(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	unregister := context.AfterFunc(s.bgCtx, cancel)
	return ctx, func() {
		unregister()
		cancel()
	}
}

// foreignEpoch stops the Store: the epoch row holds another instance's epoch.
func (s *Store) foreignEpoch(epoch int64) error {
	return s.superseded(fmt.Errorf("%w: this instance has epoch %d, the epoch row %d", ErrNotOwner, s.own.Epoch, epoch))
}

// superseded stops the Store because err (ErrNotOwner) says another instance owns the DB, and returns err.
func (s *Store) superseded(err error) error {
	s.m.notOwner.Add(1)
	s.stop(err, &s.m.epochStops)
	return err
}

// checkOwner reads the epoch row after a write affected 0 rows (7.6): that is also all a write of a
// superseded instance reports. It returns nil if this instance still owns the DB, ErrNotOwner (and stops
// the Store) if another does, and the DB's error if the read failed.
func (s *Store) checkOwner(ctx context.Context) error {
	_, err := s.readOwner(ctx)
	return err
}

// readOwner is checkOwner, and also returns the DB's timeline when this instance still owns the DB.
func (s *Store) readOwner(ctx context.Context) (timeline int64, err error) {
	cctx, cancel := s.dbCtx(ctx)
	epoch, timeline, err := s.db.Owner(cctx)
	cancel()
	switch {
	case err != nil:
		s.m.ownerCheckErrors.Add(1)
		return 0, err
	case epoch != s.own.Epoch:
		return 0, s.foreignEpoch(epoch)
	}
	return timeline, nil
}

// outcomeAfter is the answer of an until-sure loop that cannot go on because err (ErrNotOwner) says
// another instance owns the DB: no attempt can settle an earlier ambiguous one any more, so if there was
// one (unsure), the outcome is unknown.
func outcomeAfter(err error, unsure bool) error {
	if unsure {
		return fmt.Errorf("%w: an earlier attempt may have taken effect: %w", ErrOutcomeUnknown, err)
	}
	return err
}

// RunEpochCheck reads the epoch row and the timeline every EpochCheckInterval until ctx is cancelled or
// the Store stops, and stops the Store if either has changed (7.8). It bounds how long a superseded
// instance that only serves reads goes on. The caller starts it.
func (s *Store) RunEpochCheck(ctx context.Context) {
	ctx, done := s.withLife(ctx)
	defer done()
	tick := time.NewTicker(s.cfg.EpochCheckInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		// A failed read is tried again next time; another epoch stops the Store in readOwner.
		if timeline, err := s.readOwner(ctx); err == nil && timeline != s.own.Timeline {
			err := fmt.Errorf("%w: the DB was on timeline %d at startup and is now on %d: it went back in time", ErrNotOwner, s.own.Timeline, timeline)
			s.stop(err, &s.m.timelineStops)
		}
	}
}
