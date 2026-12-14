package store

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"rowsvc/internal/db/fakedb"
)

// startLoops runs s's flusher (1ms), evictor and epoch check; the returned func stops them and waits.
func startLoops(s *Store) (stop func()) {
	stops := []func(){startFlusher(s), runEvictor(s), runEpochCheck(s)}
	return func() {
		for _, stop := range stops {
			stop()
		}
	}
}

// Acceptance (design.md 12.2 M6; 12.1 item 5; hole 3): a crash during the stress workload. The new Store
// takes over at once, while the old process's late statements and its clients' current operations are
// still in flight: an old statement that would land after the new Store has loaded is what the startup
// fence must stop. The new Store runs the workload again, and every end check holds across both.
func TestCrashRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const keys, workers, ops = 4, 64, 300
		d := fakedb.New()
		a := newTestStore(t, d, evictHard)
		dr := newDriver(t, a, d, keys)
		f := startFaults(d, dr.ks)
		watchEvictions(a, f)
		stopA := startLoops(a)
		// Every late statement of A arrives only after B has loaded: the hole-3 case for each of them.
		release := f.holdLate()
		crash := make(chan struct{})
		var clients sync.WaitGroup
		// A's clients run until the crash, so that it cuts them off mid-operation; their reads after it are
		// not checked.
		clients.Go(func() { dr.run(a, workers, math.MaxInt, crash, crash) })
		time.Sleep(time.Second + time.Duration(rand.IntN(1000))*time.Millisecond)
		close(crash)
		stopA() // A's loops stop without a drain

		b := newTestStore(t, d, evictHard) // TakeOver: bump, fence
		if n := d.PendingApplicable(b.own.Epoch); n != 0 {
			t.Errorf("after TakeOver, %d statements of the old process can still apply (FencedRestart)", n)
		}
		watchEvictions(b, f)
		stopB := startLoops(b)
		clients.Wait() // A's clients finish their operation in progress, against a Store that is no longer the owner
		go func() {
			time.Sleep(500 * time.Millisecond) // B has loaded and changed rows by now
			release()
		}()
		dr.run(b, workers, ops, nil, nil)

		f.stop()
		if _, err := a.Create(context.Background(), newRow(key(t, a, 99), 99, 0)); !errors.Is(err, ErrNotOwner) {
			t.Errorf("a create on the old Store after the restart: %v, want ErrNotOwner", err) // W_ZombieStmt
		}
		a.inflight.Wait() // A's leftovers end with ErrNotOwner
		b.inflight.Wait()
		stopB()
		drain(t, b)
		checkInvariants(t, b, d)
		dr.check(b, d)
		st := d.Stats()
		nonVacuous(t, map[string]int64{
			"old statements that arrived after the restart and were fenced": int64(st.StaleExecsFenced), // W_OldUpdateAtRestart
			"writes of the old process rejected by the epoch":               int64(st.EpochRejected),    // W_ZombieStmt
			"deletes": dr.seq.Load(), "unknown outcomes": dr.outcomeUnknown.Load(),
		})
	})
}

// Acceptance (design.md 12.2 M6, hole 8): the second-instance variant. A keeps running, clients included,
// after B has taken over. A must stop within EpochCheckInterval, change nothing in the DB from then on,
// and every end check holds on B.
func TestSecondInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const keys, workers, ops = 4, 32, 600
		d := fakedb.New()
		a := newTestStore(t, d, evictHard)
		dr := newDriver(t, a, d, keys)
		f := startFaults(d, dr.ks)
		watchEvictions(a, f)
		stopA := startLoops(a)
		takenOver := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() { dr.run(a, workers, ops, a.Done(), takenOver) }) // A's clients stop when A does
		time.Sleep(time.Second)

		b := newTestStore(t, d, evictHard)
		tookOver := time.Now()
		close(takenOver)
		watchEvictions(b, f)
		stopB := startLoops(b)
		var aStopped time.Time
		wg.Go(func() {
			select {
			case <-a.Done():
				aStopped = time.Now()
			case <-time.After(time.Minute):
			}
		})
		dr.run(b, workers, ops, nil, nil)
		wg.Wait()
		if aStopped.IsZero() || aStopped.Sub(tookOver) > a.cfg.EpochCheckInterval+100*time.Millisecond {
			t.Errorf("A stopped at %v, %v after the takeover; want within EpochCheckInterval %v", aStopped, aStopped.Sub(tookOver), a.cfg.EpochCheckInterval)
		}
		f.stop()
		// A request that reaches A before its process exits still sends its write: it must change nothing.
		if _, err := a.Create(context.Background(), newRow(key(t, a, 99), 99, 0)); !errors.Is(err, ErrNotOwner) {
			t.Errorf("a create on the stopped Store: %v, want ErrNotOwner", err)
		}
		a.inflight.Wait()
		b.inflight.Wait()
		stopA()
		stopB()
		drain(t, b)
		checkInvariants(t, b, d)
		dr.check(b, d)
		st := d.Stats()
		nonVacuous(t, map[string]int64{
			"writes of A rejected by the epoch": int64(st.EpochRejected), // W_ZombieStmt, W_ZombieStoppedByEpoch
			"A's stops":                         a.m.epochStops.Load(),
			"deletes":                           dr.seq.Load(),
		})
	})
}
