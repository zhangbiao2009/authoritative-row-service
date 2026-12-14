// Package fakedb is an in-memory db.DB for tests (design.md 12.1). Hook sees every statement and injects
// faults: a statement can execute now, later or never, and its caller can be told anything. It also has
// the dedup table (I14), sessions that FenceSessions terminates, and a cross-row-constraint switch.
package fakedb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"rowsvc/internal/db"
	"rowsvc/internal/schema"
)

type Kind uint8

const (
	Select Kind = iota
	Insert
	Update
	Delete
	GenClaimed
	Fence
	UpdateBatch
	Bump         // BumpEpoch
	StartupFence // FenceBefore
	Owner
	CleanGenLog
)

// Stmt is one statement, as the hook sees it.
type Stmt struct {
	Kind     Kind
	Key      schema.Key     // not set for Fence and UpdateBatch
	Keys     []schema.Key   // UpdateBatch: the keys of its rows, in order
	Gen, Ver int64          // Gen: Insert, Update, Delete, GenClaimed; Ver: Update
	Epoch    int64          // the writer's owner epoch: Insert, Update, UpdateBatch, Delete, CleanGenLog
	Session  db.SessionID   // a new session per statement
	Sessions []db.SessionID // Fence: the sessions to terminate
	Exec     func()         // executes the statement; at most once (a second call does nothing)

	pre bool // in flight when the epoch row was bumped past Epoch: it may have read the old row (TLA EpochOk)
}

// Ambiguous returns the error of a statement whose outcome the caller cannot know.
func Ambiguous(st *Stmt, err error) error { return &db.AmbiguousError{Session: st.Session, Err: err} }

// Stats counts events tests assert on to show they reached the hard cases (tla-mapping.md section 8).
type Stats struct {
	Late             int // Execs after their call had returned
	LateEffective    int // of those, ones that changed a row or the dedup table
	GenClaimed       int // Inserts that found their gen in the dedup table
	CrossRow         int // Inserts and Deletes rejected by the cross-row switch
	Fenced           int // sessions fenced
	EpochRejected    int // writes that executed with an epoch the epoch row no longer holds: they changed nothing
	Pre              int // statements in flight at a bump, which still pass the epoch check (TLA Bump)
	FencedAtStartup  int // pending writes that FenceBefore made sure will never execute
	StaleExecsFenced int // writes that tried to execute after the startup fence had terminated their session
}

type dedupKey struct {
	key schema.Key
	gen int64
}

type DB struct {
	// Hook, if set, runs for every statement before it executes, without the DB's lock held.
	//   - nil: the statement goes on like a plain DB call: if ctx is done it is not executed (unless the hook
	//     already called Exec), else it executes now and its own result is returned.
	//   - an error: that error is returned. The statement executes only if and when the hook calls Exec:
	//     now (executed, response lost), later from any goroutine (late), or never.
	// Exec of a statement whose session was fenced does nothing. Set it before concurrent use.
	Hook func(ctx context.Context, st *Stmt) error

	// RowCheck, if set, runs on every row an Insert or Update writes; an error is a DbValsBelongToGen
	// violation. Set it before concurrent use.
	RowCheck func(r *schema.Row) error

	// Reject, if set, is a CHECK constraint: an Update or UpdateBatch that would leave a row it matches
	// fails with db.ErrRejected, and nothing of that call is written. Set it before concurrent use.
	Reject func(r *schema.Row) bool

	selects  atomic.Int64
	updates  atomic.Int64
	sessions atomic.Uint64

	mu        sync.Mutex
	rows      map[schema.Key]*schema.Row
	dedup     map[dedupKey]time.Time // row_service_gen_log (5.1): the creation time; deleted only by CleanGenLog
	epoch     int64                  // row_service_epoch (5.1)
	timeline  int64
	fencedTo  db.SessionID      // every session up to this one is terminated (FenceBefore)
	pending   map[*Stmt]bool    // sent and not executed
	deleted   map[dedupKey]bool // lives whose row a Delete removed
	crossRow  map[schema.Key]bool
	fenced    map[db.SessionID]bool
	writing   map[writer]int // Insert, Update and Delete calls in progress, per key and epoch
	stats     Stats
	violation error // the first broken assertion
}

func New() *DB {
	return &DB{
		rows:     make(map[schema.Key]*schema.Row),
		dedup:    make(map[dedupKey]time.Time),
		timeline: 1,
		pending:  make(map[*Stmt]bool),
		deleted:  make(map[dedupKey]bool),
		crossRow: make(map[schema.Key]bool),
		fenced:   make(map[db.SessionID]bool),
		writing:  make(map[writer]int),
	}
}

// Put stores a copy of r, replacing any row with the same key.
func (d *DB) Put(r *schema.Row) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rows[r.Key] = clone(r)
}

// Row returns a copy of the stored row, or nil. Unlike Select it counts nothing and runs no hook.
func (d *DB) Row(key schema.Key) *schema.Row {
	d.mu.Lock()
	defer d.mu.Unlock()
	if r, ok := d.rows[key]; ok {
		return clone(r)
	}
	return nil
}

// Claimed reports whether (key, gen) is in the dedup table. Unlike GenClaimed it counts nothing and runs
// no hook.
func (d *DB) Claimed(key schema.Key, gen int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.dedup[dedupKey{key, gen}]
	return ok
}

// Deleted reports whether a Delete removed the row of (key, gen). It counts nothing and runs no hook.
func (d *DB) Deleted(key schema.Key, gen int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deleted[dedupKey{key, gen}]
}

// SetCrossRow turns the cross-row-constraint switch of key on or off. While it is on, an Insert that would
// write the row, or a Delete that would delete it, when it executes (on time or late), is rejected with
// db.ErrCrossRow and changes nothing. An Insert whose gen is claimed, or a Delete that finds no row, never
// reaches the constraint (8.3).
func (d *DB) SetCrossRow(key schema.Key, on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.crossRow[key] = on
}

func (d *DB) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stats
}

// Selects returns the number of Select calls so far, including ones the hook failed.
func (d *DB) Selects() int { return int(d.selects.Load()) }

// Updates returns the number of Update and UpdateBatch calls so far, one per call, including ones the hook
// failed.
func (d *DB) Updates() int { return int(d.updates.Load()) }

// Violation returns the first broken assertion (tla-mapping.md section 5), or nil:
//   - OneWriterPerKey (I5): an Insert, Update or Delete of a key starts while another such call of that
//     key has not returned. A late exec, after its call returned, does not count.
//   - DbVerMonotonic: an applied write keeps the gen but does not increase ver.
//   - NoResurrection: a row is inserted for a (key, gen) whose row was deleted.
//   - DbValsBelongToGen: RowCheck rejects a row that was written.
func (d *DB) Violation() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.violation
}

func (d *DB) violateLocked(format string, args ...any) {
	if d.violation == nil {
		d.violation = fmt.Errorf(format, args...)
	}
}

// run sends st: it gives it a session and an Exec that runs execLocked once, with d.mu held, unless the
// session has been fenced; then it lets the hook decide. When the hook returns nil, or there is none, the
// statement goes on like a plain DB call: not executed if ctx is done, else executed. execLocked reports
// whether it changed a row or the dedup table.
func (d *DB) run(ctx context.Context, st *Stmt, execLocked func() bool) error {
	st.Session = db.SessionID(d.sessions.Add(1))
	d.mu.Lock()
	d.pending[st] = true
	d.mu.Unlock()
	var returned, ran, killed atomic.Bool
	defer returned.Store(true)
	var once sync.Once
	st.Exec = func() {
		once.Do(func() {
			ran.Store(true)
			d.mu.Lock()
			defer d.mu.Unlock()
			delete(d.pending, st)
			k := d.fencedLocked(st.Session)
			killed.Store(k)
			if isWrite(st.Kind) && st.Session <= d.fencedTo {
				d.stats.StaleExecsFenced++ // W_OldUpdateAtRestart: it arrived after the restart, and the fence stopped it
			}
			changed := !k && execLocked()
			if returned.Load() {
				d.stats.Late++
				if changed {
					d.stats.LateEffective++
				}
			}
		})
	}
	if d.Hook != nil {
		if err := d.Hook(ctx, st); err != nil {
			if db.NotExecuted(err) && !ran.Load() { // it never executes: it is no longer in flight
				d.mu.Lock()
				delete(d.pending, st)
				d.mu.Unlock()
			}
			return err
		}
	}
	if err := ctx.Err(); err != nil && !ran.Load() {
		return fmt.Errorf("%w: %w", db.ErrNotExecuted, err)
	}
	st.Exec()
	if killed.Load() { // the session was terminated during the call: the caller sees the connection drop
		if isWrite(st.Kind) {
			return Ambiguous(st, errTerminated)
		}
		return fmt.Errorf("%w: %w", db.ErrNotExecuted, errTerminated)
	}
	return nil
}

var errTerminated = errors.New("session terminated")

func (d *DB) fencedLocked(id db.SessionID) bool { return id <= d.fencedTo || d.fenced[id] }

// epochOk is TLA EpochOk: a write takes effect only while the epoch row holds its epoch, or if it was in
// flight when the row was bumped (it may have read the row before). d.mu held.
func (d *DB) epochOk(st *Stmt) bool { return st.Epoch == d.epoch || st.pre }

// epochOkLocked is epochOk, counting the writes it rejects.
func (d *DB) epochOkLocked(st *Stmt) bool {
	if d.epochOk(st) {
		return true
	}
	d.stats.EpochRejected++
	return false
}

func isWrite(k Kind) bool {
	return k == Insert || k == Update || k == UpdateBatch || k == Delete || k == CleanGenLog
}

// BumpEpoch is TLA Bump: the writes in flight that hold the current epoch are marked pre, then the epoch
// row goes up by one. The cutoff is the last session handed out.
func (d *DB) BumpEpoch(ctx context.Context) (epoch, cutoff int64, err error) {
	err = d.run(ctx, &Stmt{Kind: Bump}, func() bool {
		for st := range d.pending {
			if isWrite(st.Kind) && st.Epoch == d.epoch && !st.pre {
				st.pre = true
				d.stats.Pre++
			}
		}
		d.epoch++
		epoch, cutoff = d.epoch, int64(d.sessions.Load())
		return true
	})
	return epoch, cutoff, err
}

// FenceBefore is TLA FenceDrop for every session up to cutoff at once: none of their statements executes
// after it returns nil.
func (d *DB) FenceBefore(ctx context.Context, cutoff int64) (terminated int, err error) {
	err = d.run(ctx, &Stmt{Kind: StartupFence}, func() bool {
		for st := range d.pending {
			if int64(st.Session) <= cutoff && !d.fencedLocked(st.Session) {
				terminated++
				if isWrite(st.Kind) {
					d.stats.FencedAtStartup++
				}
			}
		}
		d.fencedTo = max(d.fencedTo, db.SessionID(cutoff))
		return false
	})
	return terminated, err
}

func (d *DB) Owner(ctx context.Context) (epoch, timeline int64, err error) {
	err = d.run(ctx, &Stmt{Kind: Owner}, func() bool {
		epoch, timeline = d.epoch, d.timeline
		return false
	})
	return epoch, timeline, err
}

// NewTimeline simulates a promotion or a point-in-time recovery (7.8). It runs no hook.
func (d *DB) NewTimeline() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.timeline++
}

// PendingApplicable counts the writes in flight of an epoch other than epoch that could still change
// something: not fenced, and passing the epoch check. FencedRestart (I15) is that it is 0 once a Store of
// epoch has started.
func (d *DB) PendingApplicable(epoch int64) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for st := range d.pending {
		if isWrite(st.Kind) && st.Epoch != epoch && !d.fencedLocked(st.Session) && d.epochOk(st) {
			n++
		}
	}
	return n
}

func (d *DB) CleanGenLog(ctx context.Context, before time.Time, limit int, epoch int64) (int, error) {
	n := 0
	st := &Stmt{Kind: CleanGenLog, Epoch: epoch}
	err := d.run(ctx, st, func() bool {
		if !d.epochOkLocked(st) {
			return false
		}
		for k, at := range d.dedup {
			if n == limit {
				break
			}
			if at.Before(before) {
				delete(d.dedup, k)
				n++
			}
		}
		return n > 0
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// writer is one instance's writes of one key: OneWriterPerKey (I5) is a rule of one instance, and a second
// instance's writes of the same key, at the same time, are what the epoch makes harmless (hole 8).
type writer struct {
	key   schema.Key
	epoch int64
}

// write registers a write call of key by the instance of epoch, for OneWriterPerKey; the returned func
// unregisters it.
func (d *DB) write(key schema.Key, epoch int64) (done func()) {
	w := writer{key, epoch}
	d.mu.Lock()
	if d.writing[w]++; d.writing[w] > 1 {
		d.violateLocked("OneWriterPerKey (I5): two write calls of key %q in progress at once", key)
	}
	d.mu.Unlock()
	return func() {
		d.mu.Lock()
		d.writing[w]--
		d.mu.Unlock()
	}
}

func (d *DB) checkRowLocked(r *schema.Row) {
	if d.RowCheck != nil {
		if err := d.RowCheck(r); err != nil {
			d.violateLocked("DbValsBelongToGen: key %q gen %d: %v", r.Key, r.Gen, err)
		}
	}
}

// Select returns a copy of the stored row, so neither side can change the other's.
func (d *DB) Select(ctx context.Context, key schema.Key) (*schema.Row, error) {
	d.selects.Add(1)
	var r *schema.Row
	err := d.run(ctx, &Stmt{Kind: Select, Key: key}, func() bool {
		if cur, ok := d.rows[key]; ok {
			r = clone(cur)
		}
		return false
	})
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, db.ErrNoRows
	}
	return r, nil
}

// InsertDedup executes the create statement of design.md 8.3: the dedup record and the row, in one statement.
func (d *DB) InsertDedup(ctx context.Context, r *schema.Row, epoch int64) (*schema.Row, error) {
	defer d.write(r.Key, epoch)()
	var got *schema.Row
	var res error
	st := &Stmt{Kind: Insert, Key: r.Key, Gen: r.Gen, Epoch: epoch}
	err := d.run(ctx, st, func() bool {
		// In the order of the statement (8.3): the owner check; the dedup claim; the business row only if
		// it was claimed; a cross-row constraint is checked only by an INSERT that would write the row.
		if !d.epochOkLocked(st) {
			res = db.ErrNotOwner
			return false
		}
		dk := dedupKey{r.Key, r.Gen}
		if _, ok := d.dedup[dk]; ok {
			d.stats.GenClaimed++
			res = db.ErrGenClaimed
			return false
		}
		if _, ok := d.rows[r.Key]; ok {
			d.dedup[dk] = time.Now()
			res = db.ErrDuplicate // ON CONFLICT (id) DO NOTHING: the dedup record stays
			return true
		}
		if d.crossRow[r.Key] {
			d.stats.CrossRow++
			res = db.ErrCrossRow // the whole statement is rolled back, dedup record included
			return false
		}
		d.dedup[dk] = time.Now()
		if d.deleted[dk] {
			d.violateLocked("NoResurrection: key %q gen %d inserted again after its delete", r.Key, r.Gen)
		}
		d.checkRowLocked(r)
		d.rows[r.Key] = clone(r)
		got = clone(r)
		return true
	})
	if err != nil {
		return nil, err
	}
	return got, res
}

// GenClaimed reads the dedup table.
func (d *DB) GenClaimed(ctx context.Context, key schema.Key, gen int64) (bool, error) {
	var claimed bool
	err := d.run(ctx, &Stmt{Kind: GenClaimed, Key: key, Gen: gen}, func() bool {
		_, claimed = d.dedup[dedupKey{key, gen}]
		return false
	})
	return claimed, err
}

// Delete executes DELETE WHERE key AND gen AND <the epoch is the caller's>. The dedup record stays (I14).
func (d *DB) Delete(ctx context.Context, key schema.Key, gen int64, epoch int64) (int, error) {
	defer d.write(key, epoch)()
	var res error
	n := 0
	st := &Stmt{Kind: Delete, Key: key, Gen: gen, Epoch: epoch}
	err := d.run(ctx, st, func() bool {
		if !d.epochOkLocked(st) {
			return false
		}
		if cur, ok := d.rows[key]; ok && cur.Gen == gen {
			if d.crossRow[key] { // a referencing row: checked only when a row is deleted
				d.stats.CrossRow++
				res = db.ErrCrossRow
				return false
			}
			delete(d.rows, key)
			d.deleted[dedupKey{key, cur.Gen}] = true // cur.Gen, not gen: so a Delete that ignores gen shows up
			n = 1
			return true
		}
		return false
	})
	if err != nil {
		return 0, err
	}
	return n, res
}

// FenceSessions terminates the sessions: nothing sent on them executes after it returns nil.
func (d *DB) FenceSessions(ctx context.Context, ids []db.SessionID) error {
	return d.run(ctx, &Stmt{Kind: Fence, Sessions: slices.Clone(ids)}, func() bool {
		for _, id := range ids {
			d.fenced[id] = true
		}
		d.stats.Fenced += len(ids)
		return false
	})
}

func (d *DB) Update(ctx context.Context, r *schema.Row, mask uint64, epoch int64) (int, error) {
	d.updates.Add(1)
	defer d.write(r.Key, epoch)()
	return d.updateRows(ctx, &Stmt{Kind: Update, Key: r.Key, Gen: r.Gen, Ver: r.Ver, Epoch: epoch}, []db.Write{{Row: r, Mask: mask}})
}

func (d *DB) UpdateBatch(ctx context.Context, ws []db.Write, epoch int64) (int, error) {
	d.updates.Add(1)
	keys := make([]schema.Key, len(ws))
	for i, w := range ws {
		keys[i] = w.Row.Key
		defer d.write(w.Row.Key, epoch)()
	}
	if !slices.IsSorted(keys) {
		d.mu.Lock()
		d.violateLocked("batch not in key order (design.md 8.3): %q", keys)
		d.mu.Unlock()
	}
	return d.updateRows(ctx, &Stmt{Kind: UpdateBatch, Keys: keys, Epoch: epoch}, ws)
}

// updateRows sends st, which executes the writes ws in one transaction and returns the rows affected: if
// the epoch is another's, none; if Reject matches a row one of them would leave, none is written and the
// call returns ErrRejected.
func (d *DB) updateRows(ctx context.Context, st *Stmt, ws []db.Write) (int, error) {
	var rejected error // set by the exec; read only after run returns nil, when the exec has completed
	rows := 0
	err := d.run(ctx, st, func() bool {
		if !d.epochOkLocked(st) {
			return false // 0 rows
		}
		var ns []*schema.Row
		for _, w := range ws {
			n := d.updatedLocked(w.Row, w.Mask)
			if n == nil {
				continue // 0 rows
			}
			if d.Reject != nil && d.Reject(n) {
				rejected = fmt.Errorf("%w: key %q: check constraint", db.ErrRejected, n.Key)
				return false
			}
			ns = append(ns, n)
		}
		for _, n := range ns {
			d.checkRowLocked(n)
			d.rows[n.Key] = n
		}
		rows = len(ns)
		return len(ns) > 0
	})
	if err != nil {
		return 0, err
	}
	if rejected != nil {
		return 0, rejected
	}
	return rows, nil
}

// updatedLocked returns the row that UPDATE SET <columns in mask>, ver = r.Ver WHERE key = r.Key AND
// gen = r.Gen AND ver < r.Ver would leave, or nil if it matches no row. It never inserts.
func (d *DB) updatedLocked(r *schema.Row, mask uint64) *schema.Row {
	cur, ok := d.rows[r.Key]
	if !ok || cur.Gen != r.Gen || cur.Ver >= r.Ver {
		return nil // 0 rows
	}
	if cur.Gen == r.Gen && r.Ver <= cur.Ver {
		d.violateLocked("DbVerMonotonic: key %q gen %d: ver %d written over ver %d", r.Key, r.Gen, r.Ver, cur.Ver)
	}
	n := clone(cur)
	for i := range n.Vals {
		if mask&schema.ColBit(i) != 0 {
			n.Vals[i] = r.Vals[i]
		}
	}
	n.Ver = r.Ver
	return n
}

func clone(r *schema.Row) *schema.Row {
	c := *r
	c.Vals = slices.Clone(r.Vals)
	return &c
}
