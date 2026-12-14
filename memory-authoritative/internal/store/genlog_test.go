package store

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"rowsvc/internal/db"
	"rowsvc/internal/db/fakedb"
	"rowsvc/internal/schema"
)

func runGenLogCleaner(s *Store) (stop func()) { return runLoop(s.RunGenLogCleaner) }

// Review Focus 5: a record younger than GenLogRetention stays; otherwise a late duplicate INSERT of its
// gen would get through (I14).
func TestGenLogCleanKeepsYoungRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		k1, k2 := key(t, s, 1), key(t, s, 2)
		r1 := create(t, s, newRow(k1, 1, 0))
		time.Sleep(23 * time.Hour)
		r2 := create(t, s, newRow(k2, 2, 0))
		stop := runGenLogCleaner(s)
		time.Sleep(time.Hour + s.cfg.GenLogCleanInterval + time.Second) // past t0 + 24h, one run after it
		stop()
		if d.Claimed(k1, r1.Gen) || !d.Claimed(k2, r2.Gen) {
			t.Fatalf("after cleaning: the 24h record kept %v, the 1h one kept %v; want false, true", d.Claimed(k1, r1.Gen), d.Claimed(k2, r2.Gen))
		}
		if n := s.m.genLogDeleted.Load(); n != 1 {
			t.Fatalf("genLogDeleted %d, want 1", n)
		}
	})
}

func TestGenLogCleanInBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		for i := range 2500 {
			r := &schema.Row{Key: schema.Key(fmt.Sprint(i)), Gen: 1, Vals: []any{int64(i), "a", int64(0)}}
			if _, err := d.InsertDedup(context.Background(), r, s.own.Epoch); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(s.cfg.GenLogRetention + time.Second)
		rec := script(d, nil)
		if err := s.cleanGenLog(context.Background()); err != nil {
			t.Fatalf("cleanGenLog: %v", err)
		}
		if n := len(rec.of(fakedb.CleanGenLog)); n != 3 {
			t.Fatalf("%d CleanGenLog statements, want 3 (batches of %d)", n, genLogBatch)
		}
		if n := s.m.genLogDeleted.Load(); n != 2500 {
			t.Fatalf("genLogDeleted %d, want 2500", n)
		}
	})
}

func TestGenLogCleanErrorRetriesNextRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := fakedb.New()
		s := newTestStore(t, d)
		k := key(t, s, 1)
		r := create(t, s, newRow(k, 1, 0))
		time.Sleep(s.cfg.GenLogRetention)
		script(d, map[fakedb.Kind][]step{fakedb.CleanGenLog: {fail(db.ErrNotExecuted)}})
		stop := runGenLogCleaner(s)
		defer stop()
		time.Sleep(s.cfg.GenLogCleanInterval + time.Second)
		if s.m.genLogCleanErrors.Load() != 1 || !d.Claimed(k, r.Gen) {
			t.Fatalf("after a failed run: errors %d, record kept %v; want 1, true", s.m.genLogCleanErrors.Load(), d.Claimed(k, r.Gen))
		}
		time.Sleep(s.cfg.GenLogCleanInterval)
		if d.Claimed(k, r.Gen) {
			t.Fatal("the next run did not clean the record")
		}
	})
}
