package store

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"rowsvc/internal/db/fakedb"
)

func TestShutdownFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		dirtyRows(t, s, d, 3)
		release := make(chan struct{})
		script(d, map[fakedb.Kind][]step{fakedb.Insert: {blockOn(release)}})
		k := key(t, s, 4)
		created := make(chan error, 1)
		go func() {
			_, err := s.Create(context.Background(), newRow(k, 4, 0))
			created <- err
		}()
		synctest.Wait() // the create is in flight
		go func() {
			time.Sleep(time.Second)
			close(release)
		}()
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if waited := time.Since(start); waited < time.Second {
			t.Fatalf("Shutdown returned after %v, before the create in flight had finished", waited)
		}
		if err := <-created; err != nil || d.Row(k) == nil {
			t.Fatalf("the create in flight: %v, DB row %+v", err, d.Row(k))
		}
		checkInvariants(t, s, d) // every row clean and equal to the DB's
		if s.dirtyCount.Load() != 0 || !isClosed(s.Done()) || errors.Is(s.Err(), ErrNotOwner) {
			t.Fatalf("dirtyCount %d, done %v, Err %v; want 0, stopped, a shutdown", s.dirtyCount.Load(), isClosed(s.Done()), s.Err())
		}
	})
}

// Review Focus 4: the DB cannot be written; Shutdown gives up at the deadline instead of hanging.
func TestShutdownDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		dirtyRows(t, s, d, 1)
		d.Hook = failBatches
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := s.Shutdown(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown: %v, want DeadlineExceeded", err)
		}
		if waited := time.Since(start); waited != 2*time.Second {
			t.Fatalf("Shutdown returned after %v, want 2s", waited)
		}
		if !isClosed(s.Done()) {
			t.Fatal("not stopped after a shutdown that gave up")
		}
	})
}

func TestShutdownOfStoppedStore(t *testing.T) {
	d := fakedb.New()
	a := newTestStore(t, d)
	dirtyRows(t, a, d, 1)
	newTestStore(t, d)
	if err := a.checkOwner(context.Background()); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("checkOwner: %v, want ErrNotOwner", err)
	}
	rec := script(d, nil)
	if err := a.Shutdown(context.Background()); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Shutdown of a superseded Store: %v, want ErrNotOwner", err)
	}
	if n := len(rec.of(fakedb.UpdateBatch)); n != 0 {
		t.Fatalf("%d batches sent by a superseded Store, want 0", n)
	}
}

// Final review: a Store stopped (superseded, or the DB on another timeline) while Shutdown waits for the
// creates in flight must not flush afterwards (7.8).
func TestShutdownStoppedDuringWaitDoesNotFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		dirtyRows(t, s, d, 1)
		release := make(chan struct{})
		rec := script(d, map[fakedb.Kind][]step{fakedb.Insert: {blockOn(release)}})
		go s.Create(context.Background(), newRow(key(t, s, 4), 4, 0))
		synctest.Wait()
		shut := make(chan error, 1)
		go func() { shut <- s.Shutdown(context.Background()) }()
		synctest.Wait() // Shutdown waits for the create
		s.stop(ErrNotOwner, nil)
		close(release)
		if err := <-shut; !errors.Is(err, ErrNotOwner) {
			t.Fatalf("Shutdown: %v, want ErrNotOwner", err)
		}
		if n := len(rec.of(fakedb.UpdateBatch)); n != 0 {
			t.Fatalf("%d batches sent after the Store stopped, want 0", n)
		}
	})
}
