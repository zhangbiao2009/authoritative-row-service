package fakedb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"rowsvc/internal/db"
	"rowsvc/internal/schema"
)

var _ db.DB = (*DB)(nil)

func TestSelect(t *testing.T) {
	d := New()
	ctx := context.Background()
	if _, err := d.Select(ctx, "k"); !errors.Is(err, db.ErrNoRows) {
		t.Fatalf("Select of missing key: err = %v, want ErrNoRows", err)
	}
	want := &schema.Row{Key: "k", Gen: 5, Ver: 2, Vals: []any{int64(1), "a"}}
	d.Put(want)
	r, err := d.Select(ctx, "k")
	if err != nil || !reflect.DeepEqual(r, want) {
		t.Fatalf("Select = %+v, %v; want %+v", r, err, want)
	}
	r.Vals[1] = "changed"
	if r2, _ := d.Select(ctx, "k"); r2.Vals[1] != "a" {
		t.Fatalf("modifying a returned row changed the stored row: %v", r2.Vals[1])
	}
	if n := d.Selects(); n != 3 {
		t.Fatalf("Selects = %d, want 3", n)
	}
}

func TestSelectHook(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1})
	boom := errors.New("boom")
	d.Hook = func(context.Context, *Stmt) error { return boom }
	if _, err := d.Select(context.Background(), "k"); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if n := d.Selects(); n != 1 {
		t.Fatalf("Selects = %d, want 1", n)
	}
}

func TestHookSeesEveryStatement(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 5, Ver: 2, Vals: []any{int64(0)}})
	var seen []Stmt
	d.Hook = func(_ context.Context, st *Stmt) error {
		seen = append(seen, Stmt{Kind: st.Kind, Key: st.Key, Gen: st.Gen, Ver: st.Ver, Session: st.Session})
		return nil
	}
	ctx := context.Background()
	if r, err := d.Select(ctx, "k"); err != nil || r.Ver != 2 {
		t.Fatalf("Select = %+v, %v", r, err)
	}
	if _, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 5, Ver: 3, Vals: []any{int64(9)}}, 1, 0); err != nil || d.Row("k").Ver != 3 {
		t.Fatalf("Update: err %v, row %+v", err, d.Row("k"))
	}
	if len(seen) != 2 {
		t.Fatalf("seen %+v, want 2 statements", seen)
	}
	s1, s2 := seen[0].Session, seen[1].Session
	want := []Stmt{{Kind: Select, Key: "k", Session: s1}, {Kind: Update, Key: "k", Gen: 5, Ver: 3, Session: s2}}
	if !reflect.DeepEqual(seen, want) || s1 == 0 || s2 == 0 || s1 == s2 {
		t.Fatalf("seen %+v, want %+v with distinct non-zero sessions", seen, want)
	}
}

func TestHookErrorWithoutExecDoesNotExecute(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	d.Hook = func(context.Context, *Stmt) error { return fmt.Errorf("%w", db.ErrNotExecuted) }
	_, err := d.Update(context.Background(), &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(7)}}, 1, 0)
	if !errors.Is(err, db.ErrNotExecuted) || d.Row("k").Ver != 1 {
		t.Fatalf("err %v, row %+v; want ErrNotExecuted and the row unchanged", err, d.Row("k"))
	}
}

func TestNoHookCancelledCtxIsNotExecuted(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(7)}}, 1, 0)
	if !db.NotExecuted(err) || !errors.Is(err, context.Canceled) || d.Row("k").Ver != 1 {
		t.Fatalf("err %v, row %+v; want not executed, Canceled, the row unchanged", err, d.Row("k"))
	}
}

func TestUpdateIsConditional(t *testing.T) {
	ctx := context.Background()
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 5, Ver: 2, Vals: []any{int64(1), "a", int64(10)}})
	write := func(gen, ver int64, mask uint64, vals ...any) *schema.Row {
		t.Helper()
		if _, err := d.Update(ctx, &schema.Row{Key: "k", Gen: gen, Ver: ver, Vals: vals}, mask, 0); err != nil {
			t.Fatal(err)
		}
		return d.Row("k")
	}
	// only the masked column and ver change
	got := write(5, 3, schema.ColBit(2), int64(1), "zzz", int64(11))
	want := &schema.Row{Key: "k", Gen: 5, Ver: 3, Vals: []any{int64(1), "a", int64(11)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("after update: %+v, want %+v", got, want)
	}
	// another gen, an equal ver, an older ver: no effect
	for _, c := range []struct{ gen, ver int64 }{{6, 9}, {5, 3}, {5, 2}} {
		if got := write(c.gen, c.ver, schema.ColBit(2), int64(1), "a", int64(99)); !reflect.DeepEqual(got, want) {
			t.Fatalf("gen %d ver %d: %+v, want unchanged %+v", c.gen, c.ver, got, want)
		}
	}
	// a missing row is not inserted
	if _, err := d.Update(ctx, &schema.Row{Key: "other", Gen: 1, Ver: 1, Vals: []any{int64(2), "b", int64(0)}}, 1, 0); err != nil || d.Row("other") != nil {
		t.Fatalf("update of a missing row: err %v, row %+v; want nil, nil", err, d.Row("other"))
	}
	if d.Updates() != 5 || d.Violation() != nil {
		t.Fatalf("Updates = %d, Violation = %v; want 5, nil", d.Updates(), d.Violation())
	}
}

func TestUpdateHookLateExec(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	var late func()
	d.Hook = func(_ context.Context, st *Stmt) error {
		late = st.Exec
		return Ambiguous(st, context.DeadlineExceeded)
	}
	_, err := d.Update(context.Background(), &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(7)}}, 1, 0)
	if !db.IsAmbiguous(err) || !errors.Is(err, context.DeadlineExceeded) || d.Row("k").Ver != 1 {
		t.Fatalf("err %v, ver %d; want an ambiguous DeadlineExceeded and the row unchanged", err, d.Row("k").Ver)
	}
	late()
	if r := d.Row("k"); r.Ver != 2 || r.Vals[0] != int64(7) {
		t.Fatalf("after the late exec: %+v", r)
	}
}

func TestOneWriterPerKeyIsAsserted(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	entered, release := make(chan struct{}), make(chan struct{})
	d.Hook = func(_ context.Context, st *Stmt) error {
		entered <- struct{}{}
		<-release
		st.Exec()
		return nil
	}
	var wg sync.WaitGroup
	for v := int64(2); v <= 3; v++ {
		wg.Go(func() { d.Update(context.Background(), &schema.Row{Key: "k", Gen: 1, Ver: v, Vals: []any{v}}, 1, 0) })
	}
	<-entered
	<-entered // both calls are in progress at once
	close(release)
	wg.Wait()
	if d.Violation() == nil {
		t.Fatal("two concurrent writes of one key were not reported")
	}
}

func row(gen int64, name string) *schema.Row {
	return &schema.Row{Key: "k", Gen: gen, Vals: []any{int64(1), name}}
}

// lateInsert sends an Insert of row(gen, "a") whose caller gives up; it returns the statement's Exec.
func lateInsert(t *testing.T, d *DB, gen int64) (exec func(), session db.SessionID) {
	t.Helper()
	d.Hook = func(_ context.Context, st *Stmt) error {
		exec, session = st.Exec, st.Session
		return Ambiguous(st, context.DeadlineExceeded)
	}
	defer func() { d.Hook = nil }()
	if _, err := d.InsertDedup(context.Background(), row(gen, "a"), 0); !db.IsAmbiguous(err) {
		t.Fatalf("late insert: err %v, want ambiguous", err)
	}
	return exec, session
}

func TestInsertDedup(t *testing.T) {
	ctx := context.Background()
	d := New()
	got, err := d.InsertDedup(ctx, row(100, "a"), 0)
	if err != nil || !reflect.DeepEqual(got, row(100, "a")) || !reflect.DeepEqual(d.Row("k"), got) || !d.Claimed("k", 100) {
		t.Fatalf("insert = %+v, %v; stored %+v; claimed %v", got, err, d.Row("k"), d.Claimed("k", 100))
	}
	if _, err := d.InsertDedup(ctx, row(100, "b"), 0); !errors.Is(err, db.ErrGenClaimed) || d.Row("k").Vals[1] != "a" {
		t.Fatalf("same gen again: err %v, row %+v; want ErrGenClaimed, unchanged", err, d.Row("k"))
	}
	if _, err := d.InsertDedup(ctx, row(200, "b"), 0); !errors.Is(err, db.ErrDuplicate) || !d.Claimed("k", 200) || d.Row("k").Gen != 100 {
		t.Fatalf("other gen on an existing row: err %v, claimed %v, row %+v; want ErrDuplicate, the gen burned, row gen 100",
			err, d.Claimed("k", 200), d.Row("k"))
	}
	if s := d.Stats(); s.GenClaimed != 1 {
		t.Fatalf("Stats %+v, want GenClaimed 1", s)
	}
}

func TestDeleteKeepsDedupAndChecksGen(t *testing.T) {
	ctx := context.Background()
	d := New()
	if _, err := d.InsertDedup(ctx, row(100, "a"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Delete(ctx, "k", 999, 0); err != nil || d.Row("k") == nil {
		t.Fatalf("delete of another gen: err %v, row %+v; want nil and the row kept", err, d.Row("k"))
	}
	if _, err := d.Delete(ctx, "k", 100, 0); err != nil || d.Row("k") != nil {
		t.Fatalf("delete: err %v, row %+v; want nil, no row", err, d.Row("k"))
	}
	if !d.Claimed("k", 100) {
		t.Fatal("Delete removed the dedup record (I14)")
	}
	if _, err := d.InsertDedup(ctx, row(100, "a"), 0); !errors.Is(err, db.ErrGenClaimed) || d.Row("k") != nil {
		t.Fatalf("re-insert of a deleted gen: err %v, row %+v; want ErrGenClaimed, no row", err, d.Row("k"))
	}
	if err := d.Violation(); err != nil {
		t.Fatal(err)
	}
}

func TestCrossRowSwitch(t *testing.T) {
	ctx := context.Background()
	d := New()
	d.SetCrossRow("k", true)
	if _, err := d.InsertDedup(ctx, row(100, "a"), 0); !db.IsCrossRow(err) || d.Row("k") != nil || d.Claimed("k", 100) {
		t.Fatalf("insert while blocked: err %v, row %+v, claimed %v", err, d.Row("k"), d.Claimed("k", 100))
	}
	if s := d.Stats(); s.CrossRow != 1 {
		t.Fatalf("Stats %+v, want CrossRow 1", s)
	}
	exec, _ := lateInsert(t, d, 200)
	exec() // still blocked: rejected
	if d.Row("k") != nil || d.Stats().LateEffective != 0 {
		t.Fatalf("late insert while blocked: row %+v, Stats %+v", d.Row("k"), d.Stats())
	}
	d.SetCrossRow("k", false)
	exec, _ = lateInsert(t, d, 300)
	exec()
	if r := d.Row("k"); r == nil || r.Gen != 300 {
		t.Fatalf("late insert after the switch: row %+v, want gen 300", r)
	}
	if s := d.Stats(); s.Late != 2 || s.LateEffective != 1 {
		t.Fatalf("Stats %+v, want Late 2, LateEffective 1", s)
	}
}

func TestFencedSessionNeverExecutes(t *testing.T) {
	ctx := context.Background()
	d := New()
	exec, session := lateInsert(t, d, 100)
	if err := d.FenceSessions(ctx, []db.SessionID{session}); err != nil {
		t.Fatal(err)
	}
	exec()
	if d.Row("k") != nil || d.Claimed("k", 100) || d.Stats().Fenced != 1 {
		t.Fatalf("after the fence: row %+v, claimed %v, Stats %+v", d.Row("k"), d.Claimed("k", 100), d.Stats())
	}
	exec, session = lateInsert(t, d, 200)
	boom := errors.New("not confirmed")
	d.Hook = func(context.Context, *Stmt) error { return boom }
	if err := d.FenceSessions(ctx, []db.SessionID{session}); !errors.Is(err, boom) {
		t.Fatalf("fence: err %v, want boom", err)
	}
	d.Hook = nil
	exec()
	if r := d.Row("k"); r == nil || r.Gen != 200 {
		t.Fatalf("an unconfirmed fence must fence nothing: row %+v", r)
	}
}

func TestOneWriterPerKeyAcrossKinds(t *testing.T) {
	d := New()
	entered, release := make(chan struct{}), make(chan struct{})
	d.Hook = func(_ context.Context, st *Stmt) error {
		if st.Kind == Insert {
			entered <- struct{}{}
			<-release
		}
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() { d.InsertDedup(context.Background(), row(100, "a"), 0) })
	<-entered
	d.Delete(context.Background(), "k", 100, 0) // while the Insert is in progress
	close(release)
	wg.Wait()
	if d.Violation() == nil {
		t.Fatal("an Insert and a Delete of one key in progress at once were not reported")
	}
}

func TestNoResurrectionIsAsserted(t *testing.T) {
	ctx := context.Background()
	d := New()
	d.InsertDedup(ctx, row(100, "a"), 0)
	d.Delete(ctx, "k", 100, 0)
	d.mu.Lock()
	delete(d.dedup, dedupKey{"k", 100}) // what mutation DedupDeletedWithRow does
	d.mu.Unlock()
	d.InsertDedup(ctx, row(100, "a"), 0)
	if err := d.Violation(); err == nil || !strings.Contains(err.Error(), "NoResurrection") {
		t.Fatalf("Violation = %v, want NoResurrection", err)
	}
}

func TestRowCheck(t *testing.T) {
	d := New()
	d.RowCheck = func(r *schema.Row) error {
		if r.Vals[1] == "bad" {
			return errors.New("bad value")
		}
		return nil
	}
	d.InsertDedup(context.Background(), row(100, "good"), 0)
	if err := d.Violation(); err != nil {
		t.Fatal(err)
	}
	d.InsertDedup(context.Background(), row(200, "bad"), 0) // ErrDuplicate: no row written, nothing to check
	d.Delete(context.Background(), "k", 100, 0)
	d.InsertDedup(context.Background(), row(300, "bad"), 0)
	if d.Violation() == nil {
		t.Fatal("RowCheck failure not reported")
	}
}

// A cross-row constraint is checked only by a statement that would change the row (design.md 8.3): an
// Insert whose gen is claimed stops at the dedup table, and a Delete of a row that is gone affects 0 rows.
// The until-sure loops rely on this (7.4): had an earlier attempt succeeded, the retry would not reach it.
func TestCrossRowOnlyWhenTheRowWouldChange(t *testing.T) {
	ctx := context.Background()
	d := New()
	if _, err := d.InsertDedup(ctx, row(100, "a"), 0); err != nil {
		t.Fatal(err)
	}
	d.SetCrossRow("k", true)
	if _, err := d.InsertDedup(ctx, row(100, "a"), 0); !errors.Is(err, db.ErrGenClaimed) {
		t.Fatalf("insert of a claimed gen while blocked: %v, want ErrGenClaimed", err)
	}
	if _, err := d.Delete(ctx, "k", 999, 0); err != nil {
		t.Fatalf("delete of another gen while blocked: %v, want nil (0 rows)", err)
	}
	if _, err := d.Delete(ctx, "k", 100, 0); !db.IsCrossRow(err) || d.Row("k") == nil {
		t.Fatalf("delete of the row while blocked: %v, row %+v; want a cross-row rejection, the row kept", err, d.Row("k"))
	}
}

// A hook that returns nil means "behave like the DB": a statement whose ctx is done is not executed, unless
// the hook executed it already.
func TestHookNilWithDoneCtx(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	ctx, cancel := context.WithCancel(context.Background())
	d.Hook = func(context.Context, *Stmt) error { cancel(); return nil }
	_, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(7)}}, 1, 0)
	if !db.NotExecuted(err) || d.Row("k").Ver != 1 {
		t.Fatalf("err %v, row %+v; want not executed, the row unchanged", err, d.Row("k"))
	}
	d.Hook = func(_ context.Context, st *Stmt) error { st.Exec(); return nil }
	if _, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 1, Ver: 3, Vals: []any{int64(8)}}, 1, 0); err != nil || d.Row("k").Ver != 3 {
		t.Fatalf("executed by the hook: err %v, row %+v; want nil and the write applied", err, d.Row("k"))
	}
}

// batchRows puts three rows, a, b and c, at gen 1 ver 1, and returns writes of each at ver 2 with value v.
func batchRows(d *DB, v int64) []db.Write {
	var ws []db.Write
	for _, k := range []schema.Key{"a", "b", "c"} {
		d.Put(&schema.Row{Key: k, Gen: 1, Ver: 1, Vals: []any{int64(0)}})
		ws = append(ws, db.Write{Row: &schema.Row{Key: k, Gen: 1, Ver: 2, Vals: []any{v}}, Mask: 1})
	}
	return ws
}

func TestUpdateBatchAppliesEach(t *testing.T) {
	d := New()
	ws := batchRows(d, 7)
	ws[1].Row = &schema.Row{Key: "b", Gen: 1, Ver: 1, Vals: []any{int64(7)}} // stale: ver not above the DB's
	if _, err := d.UpdateBatch(context.Background(), ws, 0); err != nil {
		t.Fatalf("UpdateBatch: %v", err)
	}
	for k, want := range map[schema.Key]int64{"a": 7, "b": 0, "c": 7} {
		if got := d.Row(k).Vals[0]; got != want {
			t.Fatalf("row %s: %v, want %d", k, got, want)
		}
	}
	if n := d.Updates(); n != 1 {
		t.Fatalf("Updates %d, want 1 (one call)", n)
	}
}

func TestUpdateBatchRejectedWritesNothing(t *testing.T) {
	d := New()
	ws := batchRows(d, 7)
	ws[1].Row.Vals[0] = int64(-1)
	d.Reject = func(r *schema.Row) bool { return r.Vals[0] == int64(-1) }
	_, err := d.UpdateBatch(context.Background(), ws, 0)
	if !errors.Is(err, db.ErrRejected) {
		t.Fatalf("err %v, want ErrRejected", err)
	}
	for _, k := range []schema.Key{"a", "b", "c"} {
		if r := d.Row(k); r.Ver != 1 {
			t.Fatalf("row %s written by a rejected batch: %+v", k, r)
		}
	}
}

func TestUpdateRejected(t *testing.T) {
	d := New()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	d.Reject = func(r *schema.Row) bool { return r.Vals[0] == int64(-1) }
	_, err := d.Update(context.Background(), &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(-1)}}, 1, 0)
	if !errors.Is(err, db.ErrRejected) || d.Row("k").Ver != 1 {
		t.Fatalf("err %v, row %+v; want ErrRejected and the row unchanged", err, d.Row("k"))
	}
}

func TestUpdateBatchLateExecIsAtomic(t *testing.T) {
	d := New()
	ws := batchRows(d, 7)
	var late func()
	d.Hook = func(_ context.Context, st *Stmt) error {
		if st.Kind != UpdateBatch || !reflect.DeepEqual(st.Keys, []schema.Key{"a", "b", "c"}) {
			t.Errorf("statement %v keys %v, want UpdateBatch of a, b, c", st.Kind, st.Keys)
		}
		late = st.Exec
		return Ambiguous(st, context.DeadlineExceeded)
	}
	if _, err := d.UpdateBatch(context.Background(), ws, 0); !db.IsAmbiguous(err) {
		t.Fatalf("err %v, want ambiguous", err)
	}
	for _, k := range []schema.Key{"a", "b", "c"} {
		if d.Row(k).Ver != 1 {
			t.Fatalf("row %s written before the exec", k)
		}
	}
	late()
	for _, k := range []schema.Key{"a", "b", "c"} {
		if r := d.Row(k); r.Ver != 2 || r.Vals[0] != int64(7) {
			t.Fatalf("row %s after the late exec: %+v", k, r)
		}
	}
	if s := d.Stats(); s.Late != 1 {
		t.Fatalf("Stats %+v, want Late 1", s)
	}
}

func TestUpdateBatchOneWriterPerKey(t *testing.T) {
	d := New()
	ws := batchRows(d, 7)
	entered, release := make(chan struct{}), make(chan struct{})
	d.Hook = func(_ context.Context, st *Stmt) error {
		if st.Kind == UpdateBatch {
			entered <- struct{}{}
			<-release
		}
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() { d.UpdateBatch(context.Background(), ws, 0) })
	<-entered
	d.Update(context.Background(), &schema.Row{Key: "b", Gen: 1, Ver: 3, Vals: []any{int64(9)}}, 1, 0) // while the batch is in progress
	close(release)
	wg.Wait()
	if d.Violation() == nil {
		t.Fatal("a batch and an Update of one key in progress at once were not reported")
	}
}

func TestUpdateBatchUnsorted(t *testing.T) {
	d := New()
	ws := batchRows(d, 7)
	ws[0], ws[2] = ws[2], ws[0]
	d.UpdateBatch(context.Background(), ws, 0)
	if err := d.Violation(); err == nil || !strings.Contains(err.Error(), "order") {
		t.Fatalf("Violation %v, want one naming the key order (design.md 8.3)", err)
	}
}

// putRow puts row k at gen 1 ver 1 and returns an update of it at ver 2.
func putRow(d *DB, k schema.Key) *schema.Row {
	d.Put(&schema.Row{Key: k, Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	return &schema.Row{Key: k, Gen: 1, Ver: 2, Vals: []any{int64(7)}}
}

func TestStaleEpochWritesNothing(t *testing.T) {
	d := New()
	ctx := context.Background()
	for range 2 {
		if _, _, err := d.BumpEpoch(ctx); err != nil {
			t.Fatal(err)
		}
	}
	a, b := putRow(d, "a"), putRow(d, "b")
	if n, err := d.Update(ctx, a, 1, 1); n != 0 || err != nil {
		t.Fatalf("Update at a stale epoch = %d, %v; want 0, nil", n, err)
	}
	if n, err := d.UpdateBatch(ctx, []db.Write{{Row: b, Mask: 1}}, 1); n != 0 || err != nil {
		t.Fatalf("UpdateBatch at a stale epoch = %d, %v; want 0, nil", n, err)
	}
	if n, err := d.Delete(ctx, "a", 1, 1); n != 0 || err != nil {
		t.Fatalf("Delete at a stale epoch = %d, %v; want 0, nil", n, err)
	}
	if _, err := d.InsertDedup(ctx, &schema.Row{Key: "c", Gen: 5, Vals: []any{int64(0)}}, 1); !errors.Is(err, db.ErrNotOwner) || d.Claimed("c", 5) {
		t.Fatalf("InsertDedup at a stale epoch: %v, claimed %v; want ErrNotOwner and no dedup record", err, d.Claimed("c", 5))
	}
	if d.Row("a").Ver != 1 || d.Row("b").Ver != 1 {
		t.Fatalf("rows changed by stale writes: %+v %+v", d.Row("a"), d.Row("b"))
	}
	if n := d.Stats().EpochRejected; n != 4 {
		t.Fatalf("EpochRejected %d, want 4", n)
	}
}

func TestRowsAffected(t *testing.T) {
	d := New()
	ctx := context.Background()
	a := putRow(d, "a")
	if n, err := d.Update(ctx, a, 1, 0); n != 1 || err != nil {
		t.Fatalf("Update = %d, %v; want 1", n, err)
	}
	if n, _ := d.Update(ctx, a, 1, 0); n != 0 {
		t.Fatalf("Update with a stale ver = %d, want 0", n)
	}
	ws := batchRows(d, 9)
	ws[1].Row.Ver = 1
	if n, err := d.UpdateBatch(ctx, ws, 0); n != 2 || err != nil {
		t.Fatalf("UpdateBatch = %d, %v; want 2", n, err)
	}
	if n, _ := d.Delete(ctx, "missing", 1, 0); n != 0 {
		t.Fatalf("Delete of a missing row = %d, want 0", n)
	}
	if n, _ := d.Delete(ctx, "a", 1, 0); n != 1 {
		t.Fatalf("Delete = %d, want 1", n)
	}
}

// lateUpdate sends an Update of k at epoch 0 whose caller is told it timed out; it returns its Exec.
func lateUpdate(t *testing.T, d *DB, k schema.Key) func() {
	t.Helper()
	var late func()
	d.Hook = func(_ context.Context, st *Stmt) error {
		late = st.Exec
		return Ambiguous(st, context.DeadlineExceeded)
	}
	defer func() { d.Hook = nil }()
	if _, err := d.Update(context.Background(), putRow(d, k), 1, 0); !db.IsAmbiguous(err) {
		t.Fatalf("late update: %v, want ambiguous", err)
	}
	return late
}

// TLA Bump: a statement in flight at the bump may have read the old epoch row, so it still passes.
func TestBumpMarksInFlightPre(t *testing.T) {
	d := New()
	late := lateUpdate(t, d, "k")
	epoch, _, err := d.BumpEpoch(context.Background())
	if err != nil || epoch != 1 {
		t.Fatalf("BumpEpoch = %d, %v; want 1", epoch, err)
	}
	late()
	if r := d.Row("k"); r.Ver != 2 {
		t.Fatalf("the in-flight statement did not apply after the bump: %+v", r)
	}
	if s := d.Stats(); s.Pre != 1 || s.EpochRejected != 0 {
		t.Fatalf("Stats %+v, want Pre 1, EpochRejected 0", s)
	}
}

// TLA FenceDrop: the startup fence kills what the bump let through.
func TestFenceBeforeKillsPending(t *testing.T) {
	d := New()
	ctx := context.Background()
	late := lateUpdate(t, d, "k")
	epoch, cutoff, err := d.BumpEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := d.PendingApplicable(epoch); got != 1 {
		t.Fatalf("PendingApplicable before the fence = %d, want 1", got)
	}
	n, err := d.FenceBefore(ctx, cutoff)
	if err != nil || n != 1 {
		t.Fatalf("FenceBefore = %d, %v; want 1, nil", n, err)
	}
	late()
	if r := d.Row("k"); r.Ver != 1 {
		t.Fatalf("a fenced statement applied: %+v", r)
	}
	if s := d.Stats(); s.FencedAtStartup != 1 {
		t.Fatalf("Stats %+v, want FencedAtStartup 1", s)
	}
	if got := d.PendingApplicable(epoch); got != 0 {
		t.Fatalf("PendingApplicable after the fence = %d, want 0", got)
	}
	if n, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 1, Ver: 3, Vals: []any{int64(8)}}, 1, epoch); n != 1 || err != nil {
		t.Fatalf("a statement after the cutoff = %d, %v; want 1: it is not fenced", n, err)
	}
}

func TestOwnerAndTimeline(t *testing.T) {
	d := New()
	ctx := context.Background()
	d.BumpEpoch(ctx)
	if e, tl, err := d.Owner(ctx); e != 1 || tl != 1 || err != nil {
		t.Fatalf("Owner = %d, %d, %v; want 1, 1", e, tl, err)
	}
	d.NewTimeline()
	if e, tl, _ := d.Owner(ctx); e != 1 || tl != 2 {
		t.Fatalf("Owner after a promotion = %d, %d; want 1, 2", e, tl)
	}
}

func TestCleanGenLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := New()
		ctx := context.Background()
		t0 := time.Now()
		d.InsertDedup(ctx, &schema.Row{Key: "old", Gen: 1, Vals: []any{int64(0)}}, 0)
		time.Sleep(2 * time.Hour)
		d.InsertDedup(ctx, &schema.Row{Key: "young", Gen: 1, Vals: []any{int64(0)}}, 0)
		if n, err := d.CleanGenLog(ctx, t0.Add(time.Hour), 10, 1); n != 0 || err != nil || !d.Claimed("old", 1) {
			t.Fatalf("CleanGenLog at a stale epoch = %d, %v; want 0 and nothing deleted", n, err)
		}
		if n, err := d.CleanGenLog(ctx, t0.Add(time.Hour), 10, 0); n != 1 || err != nil {
			t.Fatalf("CleanGenLog = %d, %v; want 1", n, err)
		}
		if d.Claimed("old", 1) || !d.Claimed("young", 1) {
			t.Fatalf("after cleaning: old claimed %v, young claimed %v; want false, true", d.Claimed("old", 1), d.Claimed("young", 1))
		}
	})
}

// Final review, Important 3: a statement whose session the startup fence terminates while the call is in
// progress gets an error, as from PG, not a success with zero values.
func TestFencedDuringCallIsAnError(t *testing.T) {
	d := New()
	ctx := context.Background()
	d.Put(&schema.Row{Key: "k", Gen: 1, Ver: 1, Vals: []any{int64(0)}})
	fenceNow := func(_ context.Context, st *Stmt) error {
		if st.Kind == Select || st.Kind == Update {
			_, cutoff, _ := d.BumpEpoch(ctx)
			d.FenceBefore(ctx, cutoff)
		}
		return nil
	}
	d.Hook = fenceNow
	if _, err := d.Select(ctx, "k"); err == nil || !db.NotExecuted(err) {
		t.Fatalf("Select fenced during the call: %v, want a not-executed error", err)
	}
	if _, err := d.Update(ctx, &schema.Row{Key: "k", Gen: 1, Ver: 2, Vals: []any{int64(7)}}, 1, 1); !db.IsAmbiguous(err) {
		t.Fatalf("Update fenced during the call: %v, want an ambiguous error", err)
	}
	if d.Row("k").Ver != 1 {
		t.Fatalf("a fenced Update applied: %+v", d.Row("k"))
	}
}
