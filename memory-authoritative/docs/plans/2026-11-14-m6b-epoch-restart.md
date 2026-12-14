# M6b: Owner Epoch, Startup Fence, Shutdown, Dedup Cleanup, Crash Recovery — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Store writes the DB only while it owns the owner epoch. A new instance takes the epoch over and fences the previous process's sessions before it loads anything. A superseded Store stops by itself. The Store shuts down gracefully and cleans the dedup table. Crash-recovery tests show holes 3 and 8 closed.

**Architecture:**
- Every write method of `db.DB` takes the caller's epoch, and UPDATE and DELETE report rows affected.
- `store.TakeOver` runs startup steps 2 and 3 of 7.8 (bump, then fence) and returns the `Ownership` that `New` needs.
- A Store watches for a foreign epoch in three places: a create answered `ErrNotOwner`, a write that affected 0 rows, and the periodic `RunEpochCheck`. On any of them it cancels its life context. Everything it runs in the background ends with that context.
- fakedb models the epoch row the way the TLA model's `Bump` and `EpochOk` do. A statement already in flight at the bump passes the epoch check (`pre`), so only the startup fence removes it.

**Tech Stack:** Go 1.25, `testing/synctest`, `log/slog`, fakedb, the M3/M4 fault injector.

**Spec:** `memory-authoritative/design.md`:
- I15 and I16;
- 5.1, the epoch and dedup tables;
- 7.6, "0 rows → check the owner epoch";
- 7.8, startup, superseded instance, timeline, graceful shutdown;
- 8.3, the epoch condition in every write and `ErrNotOwner`;
- 11.2, metrics; 11.4, `EpochCheckInterval`, `GenLog*`, `StartupFenceTimeout`;
- 12.1 item 5 and 12.2 M6.

Also `tla-mapping.md`:
- section 1, the superseded-instance row;
- section 3, `Crash`, `ZombieSend`, `Bump`, `FenceDrop`, `Restart`;
- section 5, `Plausible`, `CreateDurable`, `FencedRestart`;
- section 7, holes 3 and 8;
- section 8, the crash and zombie witnesses.

And `tla/RowService.tla`: `EpochOk`, `Bump`, `FenceDrop`, `Restart`, `ZombieSend`.

## Global Constraints

- Go 1.25, standard library only. The CLAUDE.md commands are clean after each task: `gofmt -l .`, `go vet ./...`, `go test -race ./...`.
- Every INSERT, UPDATE and DELETE carries the instance's epoch (I16). Never upsert (I6).
- Startup order is fixed (7.8): bump the epoch, then fence the sessions that started at or before the cutoff read after the bump, then load. Nothing is loaded before the fence has returned (I15).
- A superseded instance stops without flushing (7.8).
- Leaf-lock rules of 6.4; failpoints only through `Store.failpoint`; test-only code in `_test.go` or fakedb.
- design.md, the TLA model and correctness-properties.md are not changed without the user. tla-mapping.md rows are filled in as code lands.
- Long `-race` acceptance runs go in chunks of at most 50 per process (M6a: ThreadSanitizer itself crashes on longer single processes).

## Decisions (where the spec leaves a choice)

1. **The epoch is a parameter of every write; UPDATE and DELETE return rows affected.**
   - New signatures:
     - `InsertDedup(ctx, r, epoch int64) (*schema.Row, error)`;
     - `Update(ctx, r, mask, epoch) (int, error)`;
     - `UpdateBatch(ctx, ws, epoch) (int, error)`, where the count is the total over the batch;
     - `Delete(ctx, key, gen, epoch) (int, error)`.
   - `db.ErrNotOwner` is new: InsertDedup returns it when the epoch row holds another epoch, and nothing was written (8.3).
   - Writes that are not owners affect 0 rows (8.3 SQL), so the Store learns about them through the zero-row check.
   - Why a parameter and not state in the DB handle: two Stores on one fakedb must be able to hold different epochs.
2. **Startup is two DB calls, ordered by the Store.**
   - `BumpEpoch(ctx) (epoch, cutoff int64, err error)` is 7.8 step 2. `cutoff` is an opaque position: on PG, `clock_timestamp()` as UnixMicro; in fakedb, the last session number handed out.
   - `FenceBefore(ctx, cutoff int64) (terminated int, err error)` is step 3. It returns nil once no session that started at or before `cutoff` remains, other than the caller's own. An error means "not confirmed".
   - `Owner(ctx) (epoch, timeline int64, err error)` reads the epoch row and the timeline (7.6, 7.8).
   - `store.TakeOver(ctx, d) (Ownership, error)` calls BumpEpoch, then FenceBefore, then Owner, in that order. It returns `Ownership{Epoch, Timeline int64; Terminated int; FenceWait time.Duration}`.
   - The caller bounds `ctx` with `StartupFenceTimeout` (11.4) and refuses to start on an error. That caller is cmd/server (M8), so `StartupFenceTimeout` is not a Store config field.
   - `New(sch, d, own Ownership, cfg)`. TakeOver is once per service, and every table's Store gets the same Ownership.
3. **fakedb models `EpochOk` exactly.**
   - It has one epoch row, starting at 0, and a timeline starting at 1.
   - Every write statement carries its epoch in `Stmt.Epoch`, and fakedb keeps the set of statements sent and not yet executed.
   - `BumpEpoch` marks every pending statement whose epoch equals the old epoch row as `pre`, then increments the row (TLA `Bump`).
   - A write executes its effect only if its session is not fenced and (`st.Epoch == epoch row` or `st.pre`). Otherwise it affects 0 rows, and InsertDedup returns `ErrNotOwner`.
   - `FenceBefore` fences every session with a number ≤ cutoff (TLA `FenceDrop`), counts the pending statements it killed (`Stats.FencedAtStartup`), and has its own `Kind StartupFence`, so the hook can fail it.
   - `NewTimeline()` simulates a promotion.
   - New Stats: `EpochRejected` (writes that ran with a stale epoch), `Pre` (statements marked `pre`), `FencedAtStartup`.
   - `PendingApplicable(epoch int64) int` counts pending statements of other epochs that could still apply. It is the check for `FencedRestart`.
4. **Stopping.** `Store` gets a life context (`bgCtx`, 5.2), made with `context.WithCancelCause` in `New`.
   - `s.stop(cause)` cancels it once.
   - `Done() <-chan struct{}` and `Err() error` (the cause, or nil) are exported. The server (M8) closes connections and exits on `Done`.
   - Store operations do not check `Done`: Get stays lock-free, and the process exits anyway (7.8).
   - `RunFlusher`, `RunEvictor`, `RunEpochCheck` and `RunGenLogCleaner` return when their ctx or `bgCtx` is done.
   - The causes are a new store error, `ErrNotOwner = db.ErrNotOwner` (8.3 and 11.2 name it, 5.2 does not list it), and an unexported `errShutdown`. A changed timeline is `fmt.Errorf("%w: timeline %d, now %d", ErrNotOwner, ...)`: the instance no longer owns a DB it can trust.
5. **Detecting supersession** (7.8: three ways):
   1. `insertUntilSure` gets `ErrNotOwner`. It stops the Store and returns `ErrNotOwner`. Memory is unchanged.
   2. A write affected 0 rows. `s.checkOwner(ctx) error` reads `Owner`, and stops the Store on another epoch.
      - **Flush:** checked once per batch with a no-op row, and once per solo write. A failed check leaves the rows as written; the periodic check catches up within `EpochCheckInterval`.
      - **Delete:** 0 rows means success only after the check confirms ownership. If the check fails, the loop sends the DELETE again (it is idempotent). If another instance owns the epoch, the Delete returns `ErrNotOwner` and memory is unchanged.
   3. `RunEpochCheck(ctx)` runs every `EpochCheckInterval` (1s) and stops the Store on another epoch or another timeline. A failed read only counts `OwnerCheckErrors`.
6. **Graceful shutdown:** `Shutdown(ctx) error`, following 7.8.
   - The precondition is that `RunFlusher` has returned: Shutdown flushes itself, and a shard must have one flusher at a time.
   - Steps:
     1. Wait for `inflight`, bounded by ctx.
     2. Run flush rounds over all shards until every queue is empty and `dirtyCount == 0`, sleeping `FlushInterval` after a round with a failure.
     3. Stop with `errShutdown`.
   - If ctx ends first, it logs the dirty count and the oldest dirty age (`slog.Warn`), stops the Store, and returns an error wrapping `ctx.Err()`.
   - A Store that has already stopped returns `Err()` at once, without flushing.
7. **Dedup cleanup:** `CleanGenLog(ctx, before time.Time, limit int, epoch int64) (int, error)` deletes up to `limit` records older than `before`, carrying the epoch condition (I16).
   - `RunGenLogCleaner(ctx)` runs every `GenLogCleanInterval` (10min). It cleans with `before = now − GenLogRetention` (24h), in batches of `genLogBatch = 1000`, until a batch deletes fewer than the limit.
   - fakedb dedup records get a creation time.
   - The metric "row count" of 11.2 needs a PG estimate (`reltuples`) and moves to M7. M6b reports records deleted, failed runs, and the time of the last successful run (the lag).
8. **Config** (11.4): `EpochCheckInterval` 1s, `GenLogRetention` 24h, `GenLogCleanInterval` 10min, all > 0.
9. **Metrics** (11.2), added to `Stats`:
   - `Epoch`;
   - `FlushNoopRows`;
   - `NotOwner`, counting `ErrNotOwner` results and zero-row checks that found another epoch;
   - `EpochStops`, `TimelineStops`, `OwnerCheckErrors`;
   - `StartupTerminated` and `StartupFenceWait`, from the Ownership;
   - `GenLogDeleted`, `GenLogCleanErrors` and `GenLogLastClean` (a `time.Time`).
10. **The crash-recovery tests reuse the M3 stress driver.** The worker loop and history of `TestStressCreateDelete` move into a `driver` type in `stress_test.go` (`drive(s, ops, stop <-chan struct{})` plus the end checks), so that M3's test and the crash tests run the same workload and the same checks.
    - A **crash** cancels the old Store's background loops without draining, and its clients stop. The fault injector keeps its late statements in flight, and the old Store's leftover runSync goroutines keep sending: they act as the TLA model's zombie.
    - In the **second-instance variant**, the old Store's clients keep running until it is `Done`.

## Review Focus

1. **A statement of the old process sent just before the bump and executed just after it:** it must not land after the new Store has loaded. The fence kills it, because it passes the epoch check (`pre`). Test: `TestRestartFencesInFlightUpdate` (Task 2).
2. **A superseded instance that only reads:** it must still stop within `EpochCheckInterval`, without any write to tell it. Test: `TestEpochCheckStopsIdleInstance` (Task 3).
3. **A Delete whose 0 rows come from a stale epoch:** it must not answer success or publish a tombstone. Test: `TestDeleteByStaleInstanceIsNotOwner` (Task 3).
4. **Shutdown while the DB cannot be written:** it must return at the deadline with the loss reported, not hang. Test: `TestShutdownDeadline` (Task 4).
5. **Dedup cleanup must keep records younger than the retention**, otherwise a late duplicate INSERT gets through (I14). Test: `TestGenLogCleanKeepsYoungRecords` (Task 5).

---

### Task 1: The DB interface and fakedb: epoch, rows affected, startup calls, dedup cleanup

**Files:**
- Modify: `internal/db/db.go`, `internal/db/fakedb/fakedb.go`, `internal/db/fakedb/fakedb_test.go`
- Modify (mechanical, to compile): `internal/store/create.go`, `delete.go`, `flush.go` (pass `s.own.Epoch`, ignore the counts), and `store.go` (`New(sch, d, own Ownership, cfg)`, `Ownership`)
- Modify: `internal/store/get_test.go` (`newTestStore` takes the epoch over through fakedb's `BumpEpoch` directly, until Task 2), and fakedb call sites in the tests

**Interfaces:**
- Produces:
  - the decision 1 and 2 methods, and `CleanGenLog` (decision 7);
  - `db.ErrNotOwner`;
  - fakedb: `Stmt.Epoch`, `Kind`s `Bump`, `StartupFence`, `Owner` and `CleanGenLog`, `NewTimeline()`, `PendingApplicable(epoch)`, and Stats `EpochRejected`, `Pre`, `FencedAtStartup`;
  - store: `type Ownership struct{ Epoch, Timeline int64; Terminated int; FenceWait time.Duration }`, `New(sch, d, own, cfg)`, and the field `s.own`.

- [ ] **Step 1: Write the failing fakedb tests:**
  - `TestStaleEpochWritesNothing`: with the row at epoch 2, an `Update`, `UpdateBatch` and `Delete` at epoch 1 return (0, nil), and the rows are unchanged. `InsertDedup` returns `ErrNotOwner` and leaves no dedup record. `Stats().EpochRejected == 4`.
  - `TestRowsAffected`: Update of a matching row → 1. A stale ver → 0. A batch of 3 with one stale → 2. Delete of a missing row → 0.
  - `TestBumpMarksInFlightPre`: the hook keeps an Update's `Exec` at epoch 1. `BumpEpoch` → epoch 2. The late `Exec` still applies (`pre`), and `Stats().Pre == 1`.
  - `TestFenceBeforeKillsPending`: same setup, then `FenceBefore(cutoff)`. The late `Exec` changes nothing; `Stats().FencedAtStartup == 1`; `PendingApplicable(2) == 0`. A statement sent after the bump has a session above the cutoff and is not fenced.
  - `TestOwnerAndTimeline`: `Owner` returns (epoch row, 1); after `NewTimeline()`, (epoch row, 2).
  - `TestCleanGenLog` (synctest): records at t0 and at t0+2h. `CleanGenLog(before=t0+1h, limit 10)` → 1, and only the younger one is left. A stale epoch → 0 deleted.
- [ ] **Step 2:** `go test ./internal/db/...` fails to compile.
- [ ] **Step 3: Implement decisions 1-3 and 7 in db and fakedb.**
  - fakedb's `run` registers the statement as pending and records `pre`.
  - The exec checks the fence and `EpochOk`, then applies.
  - Update the store call sites mechanically (epoch from `s.own.Epoch`) and `newTestStore`.
- [ ] **Step 4:** `go test -race ./...` passes, M1-M6a included.
- [ ] **Step 5: Commit** "M6b: epoch on every write, rows affected, startup calls (db, fakedb)".

### Task 2: `TakeOver` and hole 3

**Files:** Create `internal/store/owner.go` (`TakeOver`, `checkOwner`, `stop`, `Done`, `Err`, `RunEpochCheck` in later tasks); Test: `internal/store/owner_test.go`

**Interfaces:**
- Consumes: Task 1.
- Produces: `func TakeOver(ctx context.Context, d db.DB) (Ownership, error)`. `newTestStore` uses it.

- [ ] **Step 1: Write the failing tests:**
  - `TestRestartFencesInFlightUpdate` (hole 3, Review Focus 1):
    1. Store A updates a row. Its flush is answered ambiguous, and the hook keeps the `Exec`. A is abandoned.
    2. `TakeOver` then `New` B. B Gets the row and sees the old ver, then updates it and flushes.
    3. Run A's late `Exec`.

    Expected: the DB holds B's value, and `checkInvariants(B)` passes. `Stats` of fakedb: `FencedAtStartup == 1`.
  - `TestTakeOverOrder`: a recorder sees `Bump`, then `StartupFence` with the bump's cutoff, then `Owner`, before any `Select`. `own.Epoch == 1` on a fresh fakedb and 2 on the second call.
  - `TestTakeOverFenceNotConfirmed`: the hook fails `StartupFence`. `TakeOver` returns an error, and no Store is made.
  - `TestFencedRestart`: after `TakeOver` returns, `d.PendingApplicable(own.Epoch) == 0`, with three statements of the old epoch in flight.
- [ ] **Step 2:** fails to compile (no `TakeOver`).
- [ ] **Step 3: Implement** decision 2. `FenceWait` is the time spent in `FenceBefore`.
- [ ] **Step 4:** `go test -race ./...` passes.
- [ ] **Step 5: Commit** "M6b: TakeOver: epoch bump, then the startup fence (7.8, hole 3)".

### Task 3: Supersession: zero-row checks, `ErrNotOwner`, `RunEpochCheck`, `Done`

**Files:** Modify `owner.go`, `store.go` (`bgCtx`, `ErrNotOwner`, `EpochCheckInterval`), `create.go`, `delete.go`, `flush.go`, `evict.go` (`RunEvictor` ends with `bgCtx`); Test: `owner_test.go`

**Interfaces:**
- Consumes: Tasks 1-2.
- Produces:
  - `ErrNotOwner`;
  - `func (s *Store) Done() <-chan struct{}` and `func (s *Store) Err() error`;
  - `func (s *Store) RunEpochCheck(ctx context.Context)`;
  - `s.checkOwner(ctx) error` and `s.stop(cause error)`;
  - the metrics fields `noopRows`, `notOwner`, `epochStops`, `timelineStops`, `ownerCheckErrors`.

- [ ] **Step 1: Write the failing tests:**
  - `TestSecondInstanceStopsOld` (hole 8):
    1. A and B are on one fakedb, with B taken over after A.
    2. B updates a row and flushes.
    3. A updates the same row with a higher ver and flushes.

    Expected:
    - The DB holds B's value.
    - `A.Done()` is closed right after A's flush, with no `RunEpochCheck` running, and `errors.Is(A.Err(), ErrNotOwner)`.
    - A's `noopRows == 1` and `notOwner == 1`, and B is not stopped.
  - `TestCreateByStaleInstanceIsNotOwner`: A creates after B's takeover. The Create returns `ErrNotOwner`, A is Done, the key is absent from the DB and A's memory is unchanged.
  - `TestDeleteByStaleInstanceIsNotOwner` (Review Focus 3): A deletes a row after B's takeover. The Delete returns `ErrNotOwner`; A's snap is still the row, not absent; the DB row is still there.
  - `TestDeleteZeroRowsByOwnerSucceeds`: a Delete whose first attempt was ambiguous but landed. The retry gets 0 rows, the owner check confirms, and the Delete returns nil. The Store is not stopped.
  - `TestFlushNoopByOwnerKeepsRunning`: a late flush lands first, so the next write gets 0 rows. `noopRows == 1`, the Store is not stopped, and the row is clean.
  - `TestEpochCheckStopsIdleInstance` (synctest, Review Focus 2): A runs `RunEpochCheck`, then B takes over. Within `EpochCheckInterval` + 100ms, A is Done with `ErrNotOwner`, and `epochStops == 1`.
  - `TestTimelineChangeStops` (synctest): `d.NewTimeline()`. Within `EpochCheckInterval`, A is Done, and `timelineStops == 1`.
  - `TestBackgroundEndsWhenStopped` (synctest): with `RunFlusher`, `RunEvictor` and `RunEpochCheck` running, `s.stop(...)` makes all three return. A dirty row is not flushed after the stop.
  - `TestNewRejectsBadConfig` gains `EpochCheckInterval 0`.
- [ ] **Step 2:** fails.
- [ ] **Step 3: Implement** decisions 4 and 5. A failed owner check during a Delete counts as an ambiguous attempt: back off and send again.
- [ ] **Step 4:** `go test -race ./...` passes.
- [ ] **Step 5: Commit** "M6b: a superseded Store stops (I16; 7.6, 7.8, hole 8)".

### Task 4: Graceful shutdown

**Files:** Create `internal/store/shutdown.go`; Test: `internal/store/shutdown_test.go`

**Interfaces:**
- Consumes: Task 3 (`stop`, `Done`).
- Produces: `func (s *Store) Shutdown(ctx context.Context) error`.

- [ ] **Step 1: Write the failing tests:**
  - `TestShutdownFlushes` (synctest). Three dirty rows and a Create in flight, whose Insert is held for 1s. `Shutdown(5s ctx)` returns nil only after the Create has finished. Afterwards the DB matches memory, `Done()` is closed, and `Err()` is not `ErrNotOwner`.
  - `TestShutdownDeadline` (synctest, Review Focus 4). Every batch fails. `Shutdown(2s ctx)` returns an error wrapping `context.DeadlineExceeded` at 2s, and the Store is Done.
  - `TestShutdownOfStoppedStore`. On a superseded Store, `Shutdown` returns `ErrNotOwner` at once and sends no `UpdateBatch`.
- [ ] **Step 2:** fails.
- [ ] **Step 3: Implement** decision 6.
- [ ] **Step 4:** `go test -race ./...` passes.
- [ ] **Step 5: Commit** "M6b: graceful shutdown (7.8)".

### Task 5: Dedup table cleanup

**Files:** Create `internal/store/genlog.go`; Modify `store.go` (`GenLogRetention`, `GenLogCleanInterval`); Test: `internal/store/genlog_test.go`

**Interfaces:**
- Consumes: Task 1 (`CleanGenLog`), Task 3 (`bgCtx`).
- Produces: `func (s *Store) RunGenLogCleaner(ctx context.Context)`, `genLogBatch = 1000`.

- [ ] **Step 1: Write the failing tests** (synctest):
  - `TestGenLogCleanKeepsYoungRecords` (Review Focus 5). Create k1 at t0 and k2 at t0 + 23h, then let the cleaner run past t0 + 24h + `GenLogCleanInterval`. k1's record is gone and k2's is kept (`d.Claimed`), and `genLogDeleted == 1`.
  - `TestGenLogCleanInBatches`. 2500 old records are cleaned in one run, by 3 `CleanGenLog` calls.
  - `TestGenLogCleanErrorRetriesNextRun`. The hook fails the first run; `genLogCleanErrors == 1`, and the next run cleans.
  - `TestNewRejectsBadConfig` gains `GenLogRetention 0` and `GenLogCleanInterval 0`.
- [ ] **Step 2:** fails.
- [ ] **Step 3: Implement** decision 7.
- [ ] **Step 4:** `go test -race ./...` passes.
- [ ] **Step 5: Commit** "M6b: dedup table cleanup (5.1)".

### Task 6: Metrics

**Files:** Modify `internal/store/stats.go`; Test: `stats_test.go`

- [ ] **Step 1:** extend `TestStats` with an Ownership from `TakeOver` against a fakedb that has one stale session pending. Assert:
  - `Epoch == 1`, `StartupTerminated == 1`;
  - `StartupFenceWait == 0` (synctest);
  - after a no-op flush, `FlushNoopRows == 1`;
  - after a cleaner run, `GenLogDeleted` and `GenLogLastClean`.

  `NotOwner`, `EpochStops` and `TimelineStops` are asserted in Task 3's tests through `Stats()`.
- [ ] **Step 2:** fails. **Step 3:** implement decision 9. **Step 4:** `go test -race ./...` passes.
- [ ] **Step 5: Commit** "M6b: epoch, startup and dedup metrics (11.2)".

### Task 7: Crash-recovery tests

**Files:** Modify `internal/store/stress_test.go` (extract `driver`); Create `internal/store/crash_test.go`

**Interfaces:**
- Consumes: everything above, `startFaults`, `evictHard`.
- Produces: `type driver struct{...}` with:
  - `func newDriver(t, keys int) *driver`;
  - `func (dr *driver) run(s *Store, workers, ops int, stop <-chan struct{})`;
  - `func (dr *driver) check(t, s *Store, d *fakedb.DB)`: the M3 end checks, plus `CreateDurable` and post-crash plausibility.

  `TestStressCreateDelete` becomes a thin caller, and all its assertions stay.

- [ ] **Step 1: Refactor.** `TestStressCreateDelete` passes unchanged in behavior; run it 20 times.
- [ ] **Step 2: Write `TestCrashRecovery`** (acceptance; synctest, faults on). Phase 1 is the driver on A. Crash: cancel A's loops and stop A's clients; A's late statements and leftover goroutines go on. Then `TakeOver` and B. Phase 2 is the driver on B, then the end checks on B. Assert:
  - `FencedRestart`: `d.PendingApplicable(own.Epoch) == 0` right after `TakeOver`.
  - `CreateDurable`: every gen whose Create was answered success, and for which no Delete call was made, is the DB row of its key.
  - Plausibility (S10): every DB row's gen was handed out by a Create call, and its name tag matches its gen. `RowCheck` covers `DbValsBelongToGen`, and fakedb's `NoResurrection` stays.
  - B matches the DB after a drain: `checkInvariants` and a Get of every key.
  - Witnesses: `W_Crash` (1), `W_CrashWithStmtInFlight` (pending statements at the crash > 0), `W_OldUpdateAtRestart` (`FencedAtStartup` > 0, or `Pre` > 0) and `W_ZombieStmt` (`EpochRejected` > 0), in a `nonVacuous` map.
- [ ] **Step 3: Write `TestSecondInstance`** (acceptance). The same, except A's clients and loops, including `RunEpochCheck`, keep running after B's takeover. Assert:
  - A is Done within `EpochCheckInterval` of the takeover;
  - every check above holds on B;
  - witness `W_ZombieStoppedByEpoch`: `EpochRejected` > 0 and B matches the DB.
- [ ] **Step 4:** both pass 20 times under `-race`, in chunks of 20.
- [ ] **Step 5: Commit** "M6b: crash-recovery and second-instance tests (12.1 item 5; holes 3 and 8)".

### Task 8: Mapping, acceptance, mutations

- [ ] **Step 1: Update `tla-mapping.md`:**
  - section 2, `epoch` and `net.pre`;
  - section 3, `Crash`, `ZombieSend`, `Bump`, `FenceDrop`, `Restart`;
  - section 5, the M6 rows;
  - section 7, holes 3 and 8 with the test names;
  - section 8, the crash and zombie witnesses;
  - section 1, the superseded-instance row, now with the code.

  Commit.
- [ ] **Step 2: Acceptance**, `-race`, in chunks of 50:
  - `TestCrashRecovery` and `TestSecondInstance` × 100;
  - `TestStressCreateDelete` and `TestStressUpdates` × 100;
  - `TestLinearizable` × 200;
  - the hole 3 and hole 8 tests × 50.
- [ ] **Step 3: Mutations**, each a temporary patch, a failing named test, then a revert:

| Mutation | Patch | Must fail |
|---|---|---|
| `NoStartupFence` | `TakeOver` skips `FenceBefore` | `TestRestartFencesInFlightUpdate`, `TestFencedRestart`, `TestCrashRecovery` |
| `NoEpochCondition` | fakedb ignores the epoch | `TestSecondInstanceStopsOld`, `TestSecondInstance` |
| `NoFlushOwnerCheck` | 0-row flushes skip `checkOwner` | `TestSecondInstanceStopsOld` (A not Done) |
| `DeleteZeroRowsNoCheck` | Delete takes 0 rows as success without the check | `TestDeleteByStaleInstanceIsNotOwner` |
| `NoTimelineCheck` | `RunEpochCheck` ignores the timeline | `TestTimelineChangeStops` |
| `BackgroundIgnoresStop` | `RunFlusher` ignores `bgCtx` | `TestBackgroundEndsWhenStopped` |
| `ShutdownSkipsFlush` | `Shutdown` does not flush | `TestShutdownFlushes` |
| `GenLogCleanTooYoung` | the cleaner uses `now` instead of `now − GenLogRetention` | `TestGenLogCleanKeepsYoungRecords` |
