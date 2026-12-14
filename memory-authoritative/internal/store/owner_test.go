package store

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"rowsvc/internal/db"
	"rowsvc/internal/db/fakedb"
)

// Hole 3 (design.md 13.2), Review Focus 1: the previous process's flush is still in flight at the restart.
// It passes the epoch check (it was sent before the bump), so only the startup fence keeps it from landing
// between the new Store's load and its flush, which would leave memory and the DB different for good.
func TestRestartFencesInFlightUpdate(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	k := key(t, a, 1)
	d.Put(testRow(k, 1))
	update(t, a, k, set(1, "old")) // ver 4
	var late func()
	script(d, map[fakedb.Kind][]step{fakedb.UpdateBatch: {amb(&late)}})
	flushAll(a)
	d.Hook = nil // the process dies here; its statement is still in flight

	b := newTestStore(t, d)
	if r, err := b.Get(context.Background(), k); err != nil || r.Ver != 3 {
		t.Fatalf("B's load = %+v, %v; want ver 3", r, err)
	}
	late()                              // the old statement arrives after B's load
	r := update(t, b, k, set(1, "new")) // ver 4 as well
	flushAll(b)
	dbMatches(t, d, r)
	checkInvariants(t, b, d)
	if n := d.Stats().FencedAtStartup; n != 1 {
		t.Fatalf("FencedAtStartup %d, want 1", n)
	}
}

func TestTakeOverOrder(t *testing.T) {
	d := fakedb.New()
	rec := script(d, nil)
	own, err := TakeOver(context.Background(), d)
	if err != nil || own.Epoch != 1 || own.Timeline != 1 {
		t.Fatalf("TakeOver = %+v, %v; want epoch 1, timeline 1", own, err)
	}
	var kinds []fakedb.Kind
	for _, st := range rec.seen {
		kinds = append(kinds, st.Kind)
	}
	if want := []fakedb.Kind{fakedb.Bump, fakedb.StartupFence, fakedb.Owner}; !slices.Equal(kinds, want) {
		t.Fatalf("statements %v, want %v: bump, then fence, then read the owner (7.8)", kinds, want)
	}
	if own, _ := TakeOver(context.Background(), d); own.Epoch != 2 {
		t.Fatalf("second TakeOver: epoch %d, want 2", own.Epoch)
	}
}

func TestTakeOverFenceNotConfirmed(t *testing.T) {
	d := fakedb.New()
	script(d, map[fakedb.Kind][]step{fakedb.StartupFence: {fail(db.ErrNotExecuted)}})
	if own, err := TakeOver(context.Background(), d); err == nil {
		t.Fatalf("TakeOver = %+v, nil; want an error: the fence was not confirmed, refuse to start", own)
	}
}

// FencedRestart (I15, tla-mapping.md section 5): once TakeOver has returned, nothing the previous process
// sent can still apply.
func TestFencedRestart(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d, oneShard, func(c *Config) { c.FlushBatchMax = 1 })
	dirtyRows(t, a, d, 3)
	var lates [3]func()
	script(d, map[fakedb.Kind][]step{fakedb.UpdateBatch: {amb(&lates[0]), amb(&lates[1]), amb(&lates[2])}})
	for range 3 {
		flushAll(a) // a failed batch ends the round: one statement in flight per round
	}
	d.Hook = nil
	if n := d.PendingApplicable(a.own.Epoch + 1); n != 3 {
		t.Fatalf("statements in flight before the restart: %d, want 3", n)
	}
	own, err := TakeOver(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if n := d.PendingApplicable(own.Epoch); n != 0 {
		t.Fatalf("after TakeOver, %d statements of the old process can still apply, want 0", n)
	}
	if own.Terminated != 3 {
		t.Fatalf("Terminated %d, want 3", own.Terminated)
	}
}

func runEpochCheck(s *Store) (stop func()) { return runLoop(s.RunEpochCheck) }

// Hole 8 (design.md 13.2): a second instance takes the DB over while the first keeps running. The first
// one's next flush changes nothing, affects 0 rows, and the owner check that follows stops it.
func TestSecondInstanceStopsOld(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	k := key(t, a, 1)
	d.Put(testRow(k, 1))
	update(t, a, k, set(1, "a1"))
	b := newTestStore(t, d)
	rb := update(t, b, k, set(1, "b")) // ver 4
	flushAll(b)
	update(t, a, k, set(1, "a2")) // ver 5: it would win, were it written
	flushAll(a)
	dbMatches(t, d, rb)
	if !isClosed(a.Done()) || !errors.Is(a.Err(), ErrNotOwner) {
		t.Fatalf("A after its flush: done %v, Err %v; want stopped with ErrNotOwner", isClosed(a.Done()), a.Err())
	}
	if a.m.noopRows.Load() != 1 || a.m.notOwner.Load() != 1 || a.m.epochStops.Load() != 1 {
		t.Fatalf("A: noopRows %d, notOwner %d, epochStops %d; want 1, 1, 1", a.m.noopRows.Load(), a.m.notOwner.Load(), a.m.epochStops.Load())
	}
	if isClosed(b.Done()) {
		t.Fatalf("B stopped: %v", b.Err())
	}
}

func TestCreateByStaleInstanceIsNotOwner(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	newTestStore(t, d)
	k := key(t, a, 7)
	if _, err := a.Create(context.Background(), newRow(k, 7, 0)); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Create by a superseded Store: %v, want ErrNotOwner", err)
	}
	if !isClosed(a.Done()) || d.Row(k) != nil || entryOf(a, k).snap.Load() != absent {
		t.Fatalf("done %v, DB row %+v, snap %+v; want stopped, no row, absent", isClosed(a.Done()), d.Row(k), entryOf(a, k).snap.Load())
	}
}

// Review Focus 3: 0 rows from a stale epoch is not "already deleted".
func TestDeleteByStaleInstanceIsNotOwner(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	k := key(t, a, 1)
	d.Put(testRow(k, 1))
	if _, err := a.Get(context.Background(), k); err != nil {
		t.Fatal(err)
	}
	newTestStore(t, d)
	if err := a.Delete(context.Background(), k, 0); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Delete by a superseded Store: %v, want ErrNotOwner", err)
	}
	if r := entryOf(a, k).snap.Load(); r == absent || d.Row(k) == nil || !isClosed(a.Done()) {
		t.Fatalf("snap %+v, DB row %+v, done %v; want the row kept in both, A stopped", r, d.Row(k), isClosed(a.Done()))
	}
}

func TestDeleteZeroRowsByOwnerSucceeds(t *testing.T) {
	d := fakedb.New()
	s := newTestStore(t, d)
	k := key(t, s, 1)
	d.Put(testRow(k, 1))
	if _, err := s.Get(context.Background(), k); err != nil {
		t.Fatal(err)
	}
	script(d, map[fakedb.Kind][]step{fakedb.Delete: {lost}}) // deleted, answer lost: the retry finds 0 rows
	if err := s.Delete(context.Background(), k, 0); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if isClosed(s.Done()) || d.Row(k) != nil || entryOf(s, k).snap.Load() != absent {
		t.Fatalf("done %v, DB row %+v; want running, the row deleted", isClosed(s.Done()), d.Row(k))
	}
}

func TestFlushNoopByOwnerKeepsRunning(t *testing.T) {
	d := fakedb.New()
	s := newTestStore(t, d)
	k := key(t, s, 1)
	d.Put(testRow(k, 1))
	update(t, s, k, set(1, "x"))
	script(d, map[fakedb.Kind][]step{fakedb.UpdateBatch: {lost}}) // written, answer lost: the rewrite is a no-op
	flushAll(s)
	d.Hook = nil
	flushAll(s)
	if got := bookkeeping(s, k); got != clean || isClosed(s.Done()) || s.m.noopRows.Load() != 1 {
		t.Fatalf("%s, done %v, noopRows %d; want clean, running, 1", got, isClosed(s.Done()), s.m.noopRows.Load())
	}
	checkInvariants(t, s, d)
}

// Review Focus 2: an instance that only reads learns of its successor from the periodic check.
func TestEpochCheckStopsIdleInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		a := newTestStore(t, d)
		stop := runEpochCheck(a)
		defer stop()
		newTestStore(t, d)
		select {
		case <-a.Done():
		case <-time.After(a.cfg.EpochCheckInterval + 100*time.Millisecond):
			t.Fatal("A still running after EpochCheckInterval")
		}
		if !errors.Is(a.Err(), ErrNotOwner) || a.m.epochStops.Load() != 1 {
			t.Fatalf("Err %v, epochStops %d; want ErrNotOwner, 1", a.Err(), a.m.epochStops.Load())
		}
	})
}

func TestTimelineChangeStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		stop := runEpochCheck(s)
		defer stop()
		d.NewTimeline()
		select {
		case <-s.Done():
		case <-time.After(s.cfg.EpochCheckInterval + 100*time.Millisecond):
			t.Fatal("still running after a new timeline")
		}
		if !errors.Is(s.Err(), ErrNotOwner) || s.m.timelineStops.Load() != 1 {
			t.Fatalf("Err %v, timelineStops %d; want ErrNotOwner, 1", s.Err(), s.m.timelineStops.Load())
		}
	})
}

// A stopped Store does not flush (7.8): every background loop ends with it.
func TestBackgroundEndsWhenStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		k := dirtyRows(t, s, d, 1)[0]
		var wg sync.WaitGroup
		ctx, cancel := context.WithCancel(context.Background()) // cancelled only if the stop does not end them
		defer cancel()
		wg.Go(func() { s.RunFlusher(ctx) })
		wg.Go(func() { s.RunEvictor(ctx) })
		wg.Go(func() { s.RunEpochCheck(ctx) })
		s.stop(errors.New("test stop"), nil)
		ended := make(chan struct{})
		go func() {
			wg.Wait()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(time.Minute):
			cancel()
			<-ended
			t.Fatal("background loops still running a minute after the stop")
		}
		if n := d.Updates(); n != 0 || bookkeeping(s, k) == clean {
			t.Fatalf("Updates %d, %s: a stopped Store flushed", n, bookkeeping(s, k))
		}
	})
}

// takeOverNow is a step that runs a takeover by another instance in the middle of a statement.
func takeOverNow(t *testing.T, d *fakedb.DB) {
	t.Helper()
	if _, err := TakeOver(context.Background(), d); err != nil {
		t.Errorf("TakeOver: %v", err)
	}
}

// Final review, Important 1: an attempt was ambiguous (it executed, its answer was lost), then another
// instance took over. The retry is answered ErrNotOwner, but the create may have happened: the answer is
// an unknown outcome, never "not done".
func TestCreateUnsureThenNotOwnerIsUnknown(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	k := key(t, a, 7)
	script(d, map[fakedb.Kind][]step{fakedb.Insert: {func(st *fakedb.Stmt) error {
		st.Exec()
		takeOverNow(t, d)
		return fakedb.Ambiguous(st, context.DeadlineExceeded)
	}}})
	_, err := a.Create(context.Background(), newRow(k, 7, 0))
	if !errors.Is(err, ErrOutcomeUnknown) || d.Row(k) == nil {
		t.Fatalf("Create = %v, DB row %+v; want ErrOutcomeUnknown: the first attempt took effect", err, d.Row(k))
	}
	if entryOf(a, k).snap.Load() != absent || !isClosed(a.Done()) {
		t.Fatalf("snap %+v, done %v; want memory unchanged and A stopped", entryOf(a, k).snap.Load(), isClosed(a.Done()))
	}
}

func TestDeleteUnsureThenNotOwnerIsUnknown(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	k := key(t, a, 1)
	d.Put(testRow(k, 1))
	if _, err := a.Get(context.Background(), k); err != nil {
		t.Fatal(err)
	}
	script(d, map[fakedb.Kind][]step{fakedb.Delete: {func(st *fakedb.Stmt) error {
		st.Exec()
		takeOverNow(t, d)
		return fakedb.Ambiguous(st, context.DeadlineExceeded)
	}}})
	err := a.Delete(context.Background(), k, 0)
	if !errors.Is(err, ErrOutcomeUnknown) || d.Row(k) != nil {
		t.Fatalf("Delete = %v, DB row %+v; want ErrOutcomeUnknown: the first attempt deleted the row", err, d.Row(k))
	}
}
