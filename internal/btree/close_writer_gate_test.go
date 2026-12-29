package btree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// DB.Close ends a write transaction it finds, whatever its goroutine is
// doing. These tests pin how: Close waits for the transaction's call in
// flight (writerGate), then rolls back and tears down, and every later call
// of the transaction is refused with ErrClosed before it touches a page.

// closeFromCall starts db.Close on its own goroutine from inside a call of
// the write transaction and returns once Close has closed the gate, found
// the call in flight and is about to wait for it. The returned channel
// yields Close's result.
func closeFromCall(t *testing.T, db *DB) chan error {
	t.Helper()
	waiting := make(chan struct{})
	testWriterGateWaitingHook = func() { close(waiting) }
	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	select {
	case <-waiting:
	case err := <-done:
		t.Fatalf("Close returned (%v) with a call of the write transaction in flight", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not reach the wait at the writer gate")
	}
	testWriterGateWaitingHook = nil
	return done
}

// holdCloseAtDrain makes db.Close stop once it has closed the writer gate
// and found it empty, before the forced rollback. It returns a channel that
// is closed when Close stands there, and the function that lets it go on.
func holdCloseAtDrain(t *testing.T) (drained chan struct{}, release func()) {
	t.Helper()
	drained = make(chan struct{})
	hold := make(chan struct{})
	testWriterGateDrainedHook = func() {
		close(drained)
		<-hold
	}
	var once sync.Once
	release = func() { once.Do(func() { close(hold) }) }
	t.Cleanup(func() {
		release()
		testWriterGateDrainedHook = nil
	})
	return drained, release
}

func TestClose_WaitsForWriterCallInFlight(t *testing.T) {
	for _, mode := range []struct {
		name string
		opts Options
		// arm installs a hook that calls fire once, inside a Put of tx.
		arm func(t *testing.T, db *DB, fire func())
	}{
		{
			// Inside writeCells, before it writes the page: the point at
			// which a torn-down cache made the resumed Put panic.
			name: "in a page rebuild",
			opts: Options{DisableAutoCheckpoint: true},
			arm: func(t *testing.T, db *DB, fire func()) {
				setRebuildPageFaultHook(func(*page) error { fire(); return nil })
				t.Cleanup(func() { setRebuildPageFaultHook(nil) })
			},
		},
		{
			name: "in a page rebuild, InMemory",
			opts: Options{InMemory: true},
			arm: func(t *testing.T, db *DB, fire func()) {
				setRebuildPageFaultHook(func(*page) error { fire(); return nil })
				t.Cleanup(func() { setRebuildPageFaultHook(nil) })
			},
		},
		{
			// Inside pagerStress, a spill about to write to the log: the
			// point at which the resumed Put reported a healthy file corrupt.
			name: "in a spill",
			opts: Options{CacheSize: closeRescueCache, DisableAutoCheckpoint: true},
			arm: func(t *testing.T, db *DB, fire func()) {
				fillWriterCacheDirty(t, db.pager)
				testStressGuardPassedHook = fire
				t.Cleanup(func() { testStressGuardPassedHook = nil })
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.db")
			db, err := testOpen(t, path, mode.opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			createNS(t, db, "t")
			putN(t, db, "t", closeRescueRows, closeRescueValSize)

			tx, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := tx.GetNamespace("t")
			require.NoError(t, err)
			cur := tx.NewCursor(ns)
			require.NoError(t, cur.First())

			var (
				fired    bool
				closed   chan error
				returned bool // Close returned while the call was in flight
			)
			mode.arm(t, db, func() {
				if fired {
					return
				}
				fired = true
				// closeFromCall returns with Close in the gate's wait, which
				// only this call's return ends.
				closed = closeFromCall(t, db)
				select {
				case <-closed:
					returned = true
				default:
				}
			})

			// The call in which the hook fires runs to its end, undisturbed:
			// no panic, no error.
			for i := closeRescueRows + 1; i <= closeRescueRows+200 && !fired; i++ {
				require.NoError(t, tx.Put(ns, closeRescueKey(i), bytes.Repeat([]byte{0xEE}, 1500)))
			}
			require.True(t, fired, "the hook did not fire")
			require.False(t, returned, "Close returned while a call of the write transaction was in flight")

			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("Close did not return after the call in flight ended")
			}

			// Every later call of the transaction is refused, reads included,
			// and none of them panics on the cache Close freed.
			require.ErrorIs(t, tx.Put(ns, closeRescueKey(1), []byte("x")), ErrClosed)
			require.ErrorIs(t, tx.Delete(ns, closeRescueKey(1)), ErrClosed)
			_, err = tx.Get(ns, closeRescueKey(1))
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.Has(ns, closeRescueKey(1))
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.SeekKey(ns, closeRescueKey(1))
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.Count(ns)
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.NamespaceSize(ns)
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.GetNamespace("t")
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.CreateNamespace("u")
			require.ErrorIs(t, err, ErrClosed)
			require.ErrorIs(t, tx.DeleteNamespace("t"), ErrClosed)
			require.ErrorIs(t, tx.RenameNamespace("t", "v"), ErrClosed)
			_, err = tx.Savepoint()
			require.ErrorIs(t, err, ErrClosed)
			require.ErrorIs(t, tx.RollbackToSavepoint(0), ErrClosed)
			require.ErrorIs(t, tx.ReleaseSavepoint(0), ErrClosed)
			require.False(t, tx.HasChanges())

			require.ErrorIs(t, cur.Next(), ErrClosed)
			require.ErrorIs(t, cur.Previous(), ErrClosed)
			require.ErrorIs(t, cur.First(), ErrClosed)
			require.ErrorIs(t, cur.Last(), ErrClosed)
			require.ErrorIs(t, cur.Seek(closeRescueKey(1)), ErrClosed)
			require.ErrorIs(t, cur.SeekNear(closeRescueKey(1)), ErrClosed)
			require.ErrorIs(t, cur.SeekExact(closeRescueKey(1)), ErrClosed)
			require.ErrorIs(t, cur.Skip(1), ErrClosed)
			require.ErrorIs(t, cur.SkipBackward(1), ErrClosed)
			_, err = cur.Key()
			require.ErrorIs(t, err, ErrClosed)
			_, err = cur.Value()
			require.ErrorIs(t, err, ErrClosed)
			_, err = cur.AppendValue(nil)
			require.ErrorIs(t, err, ErrClosed)
			_, err = cur.AppendValueByKey(closeRescueKey(1), nil)
			require.ErrorIs(t, err, ErrClosed)
			_, err = cur.CountUntil(nil, false)
			require.ErrorIs(t, err, ErrClosed)
			_, err = cur.RangeFraction(nil, nil)
			require.ErrorIs(t, err, ErrClosed)
			cur.Close()
			late := tx.NewCursor(ns)
			require.ErrorIs(t, late.First(), ErrClosed)
			late.Close()

			require.ErrorIs(t, tx.Commit(), ErrClosed)

			if mode.opts.InMemory {
				return
			}
			// The transaction was rolled back, spilled pages and all.
			db, err = testOpen(t, path, Options{})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			require.Equal(t, closeRescueRows, countKeys(t, db, "t"))
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// Between two calls of its transaction the writer's goroutine is not in the
// gate: Close called there, by that goroutine or another, does not wait.
func TestClose_ByWriterGoroutineBetweenCalls(t *testing.T) {
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{})
	require.NoError(t, err)
	createNS(t, db, "t")
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, closeRescueKey(1), []byte("x")))
	cur := tx.NewCursor(ns)
	require.NoError(t, cur.First())

	require.NoError(t, db.Close())

	require.ErrorIs(t, tx.Put(ns, closeRescueKey(2), []byte("x")), ErrClosed)
	cur.Close()
	require.NoError(t, tx.Rollback())
}

// A call that panics leaves the gate: Close after it does not wait for a
// call that will never return.
func TestClose_AfterWriterCallPanicked(t *testing.T) {
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{})
	require.NoError(t, err)
	createNS(t, db, "t")
	putN(t, db, "t", 200, 500)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)

	setRebuildPageFaultHook(func(*page) error { panic("page rebuild") })
	func() {
		defer func() {
			setRebuildPageFaultHook(nil)
			require.Equal(t, "page rebuild", recover())
		}()
		for i := 1000; i < 1200; i++ {
			_ = tx.Put(ns, closeRescueKey(i), bytes.Repeat([]byte{0xEE}, 1500))
		}
	}()
	require.Zero(t, db.pager.wgate.n.Load(), "the panicked call is still counted")

	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for a call that panicked")
	}
}

func TestWriterGate(t *testing.T) {
	t.Run("open: calls nest and leave nothing behind", func(t *testing.T) {
		g := newWriterGate()
		require.NoError(t, g.enter())
		require.NoError(t, g.enter())
		g.leave()
		g.leave()
		require.Zero(t, g.n.Load())
		require.False(t, g.closed())
	})
	t.Run("close with nothing in flight returns and refuses", func(t *testing.T) {
		g := newWriterGate()
		g.close()
		require.True(t, g.closed())
		require.ErrorIs(t, g.enter(), ErrClosed)
		require.ErrorIs(t, g.enter(), ErrClosed)
		require.Equal(t, int32(writerGateClosed), g.n.Load(), "a refused call is not counted")
	})
	t.Run("close waits for the call in flight, calls it makes included", func(t *testing.T) {
		g := newWriterGate()
		require.NoError(t, g.enter())
		done := make(chan struct{})
		go func() { g.close(); close(done) }()
		for !g.closed() {
			time.Sleep(time.Millisecond)
		}
		// The call in flight goes on to make another: let in, not refused.
		require.NoError(t, g.enter())
		g.leave()
		select {
		case <-done:
			t.Fatal("close returned with a call in flight")
		case <-time.After(50 * time.Millisecond):
		}
		g.leave()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("close did not return after the last call left")
		}
		require.ErrorIs(t, g.enter(), ErrClosed)
	})
}

// Once the gate is closed and empty, every call is refused, also when two
// goroutines call at once. The API excludes two goroutines on one
// transaction, but a refused call must not count: counted, even for a
// moment, it is a call in flight to the other goroutine, whose call then
// passes for a nested one and is let in.
func TestWriterGate_DrainedRefusesRacingCalls(t *testing.T) {
	const iterations, calls = 200, 1000
	for i := range iterations {
		g := newWriterGate()
		g.close()
		var admitted atomic.Int32
		var start, wg sync.WaitGroup
		start.Add(1)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				start.Wait()
				for range calls {
					if g.enter() == nil {
						admitted.Add(1)
						g.leave()
					}
				}
			}()
		}
		start.Done()
		wg.Wait()
		require.Zero(t, admitted.Load(), "iteration %d: calls let in after the drain", i)
		require.Equal(t, int32(writerGateClosed), g.n.Load(), "iteration %d", i)
	}
}

// Close races a writer that puts, reads and scans without a pause. Run under
// the race detector, this is the test of the gate: before it, pcache.destroy
// raced the writer's page accesses, and without -race the writer panicked on
// a nil page buffer or returned ErrCorrupt.
func TestClose_DuringRunningWriter(t *testing.T) {
	for _, mode := range []struct {
		name string
		opts Options
	}{
		{"file", Options{CacheSize: closeRescueCache}},
		{"InMemory", Options{InMemory: true}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			iters := 100
			if testing.Short() {
				iters = 10
			}
			dir := t.TempDir()
			for it := 0; it < iters; it++ {
				db, err := testOpen(t, filepath.Join(dir, "a.db"), mode.opts)
				require.NoError(t, err)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.CreateNamespace("t")
				if errors.Is(err, ErrNamespaceExists) {
					ns, err = tx.GetNamespace("t")
				}
				require.NoError(t, err)

				var (
					wg       sync.WaitGroup
					started  = make(chan struct{})
					panicked atomic.Value
					opErr    error
				)
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() {
						if r := recover(); r != nil {
							panicked.Store(r)
						}
					}()
					var once sync.Once
					defer once.Do(func() { close(started) })
					cur := tx.NewCursor(ns)
					defer cur.Close()
					val := bytes.Repeat([]byte{0xAB}, 700)
					// failed reports an error; missing lets through a key the
					// loop's own deletes removed, for the calls that look one
					// up.
					failed := func(err error) bool {
						opErr = err
						return err != nil
					}
					missing := func(err error) error {
						if errors.Is(err, ErrKeyNotFound) {
							return nil
						}
						return err
					}
					for i := 0; ; i++ {
						if i == 20 {
							once.Do(func() { close(started) })
						}
						if failed(tx.Put(ns, closeRescueKey(i), val)) {
							return
						}
						if _, err := tx.Get(ns, closeRescueKey(i/2)); failed(missing(err)) {
							return
						}
						if failed(cur.Seek(closeRescueKey(i / 3))) {
							return
						}
						if _, err := cur.Key(); failed(missing(err)) {
							return
						}
						if i%64 == 0 && failed(missing(tx.Delete(ns, closeRescueKey(i/4)))) {
							return
						}
					}
				}()
				<-started
				time.Sleep(time.Duration(it%5) * 200 * time.Microsecond)
				require.NoError(t, db.Close())
				wg.Wait()
				require.Nil(t, panicked.Load(), "the writer panicked")
				require.ErrorIs(t, opErr, ErrClosed)
				require.ErrorIs(t, tx.Commit(), ErrClosed)
			}
		})
	}
}

// Closing the gate is the one decision that ends the write transaction:
// once a call of it has been refused, its Commit is refused too. Close is
// held between the gate and the forced rollback, where the pager is still
// in the writer state; a statement of the layer above that failed there has
// its savepoint rollback refused, and a parent Commit that got through
// would publish the half of the statement that was written.
func TestClose_CommitRefusedOnceGateClosed(t *testing.T) {
	for _, end := range []string{"Commit", "Rollback"} {
		t.Run(end, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.db")
			db, err := testOpen(t, path, Options{DisableAutoCheckpoint: true})
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			createNS(t, db, "t")
			putN(t, db, "t", 10, 100)

			tx, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := tx.GetNamespace("t")
			require.NoError(t, err)
			// The statement: a savepoint, and the first half of its writes.
			sp, err := tx.Savepoint()
			require.NoError(t, err)
			require.NoError(t, tx.Delete(ns, closeRescueKey(1)))

			drained, release := holdCloseAtDrain(t)
			closed := make(chan error, 1)
			go func() { closed <- db.Close() }()
			select {
			case <-drained:
			case <-time.After(10 * time.Second):
				t.Fatal("Close did not reach the forced rollback")
			}
			require.Equal(t, pagerWriter, pagerState(db.pager.state.Load()))

			// The statement fails and cannot be undone...
			require.ErrorIs(t, tx.Put(ns, closeRescueKey(1), []byte("x")), ErrClosed)
			require.ErrorIs(t, tx.RollbackToSavepoint(sp), ErrClosed)
			// ...so the transaction cannot be committed either.
			if end == "Commit" {
				require.ErrorIs(t, tx.Commit(), ErrClosed)
			} else {
				require.NoError(t, tx.Rollback())
			}
			require.ErrorIs(t, tx.Commit(), ErrTxClosed)

			release()
			require.NoError(t, <-closed)

			db, err = testOpen(t, path, Options{})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			require.Equal(t, 10, countKeys(t, db, "t"), "the refused transaction's delete was committed")
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// The call in flight leaves and its goroutine goes straight on to Commit:
// the gate was closed while the call ran, so the Commit is refused, whoever
// comes first to writerOpMu.
func TestClose_CommitRightAfterCallInFlight(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.db")
	db, err := testOpen(t, path, Options{DisableAutoCheckpoint: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createNS(t, db, "t")
	putN(t, db, "t", closeRescueRows, closeRescueValSize)

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)

	// Close is held after the gate so that the Commit below is the first
	// to writerOpMu.
	_, release := holdCloseAtDrain(t)
	var (
		fired  bool
		closed chan error
	)
	setRebuildPageFaultHook(func(*page) error {
		if !fired {
			fired = true
			closed = closeFromCall(t, db)
		}
		return nil
	})
	t.Cleanup(func() { setRebuildPageFaultHook(nil) })
	for i := closeRescueRows + 1; i <= closeRescueRows+200 && !fired; i++ {
		require.NoError(t, tx.Put(ns, closeRescueKey(i), bytes.Repeat([]byte{0xEE}, 1500)))
	}
	require.True(t, fired, "the hook did not fire")
	require.ErrorIs(t, tx.Commit(), ErrClosed)
	release()
	require.NoError(t, <-closed)

	db, err = testOpen(t, path, Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.Equal(t, closeRescueRows, countKeys(t, db, "t"), "a Commit after the gate closed was published")
	require.NoError(t, db.IntegrityCheck())
}

// The gate counts calls, not transactions. Writer A's Commit or Rollback
// leaves it before the write lock passes on, as SQLite's COMMIT releases the
// write lock inside the step that holds the connection mutex, and the next
// BEGIN is another step that takes it (vdbe.c:4042, pager.c:2142,
// vdbeapi.c:923). Writer B begins at the handoff itself, from a hook that
// A's releaseWriterLocks runs right after it releases the write lock, in
// the same deferred call, and Close comes after B's first call: had A's
// count still been in the gate, B's Commit would have passed for a call
// nested in it and published B's writes after the gate closed. So the test
// fails if the release leaves the gate after the write lock, wherever it
// does.
func TestClose_NextWriterCommitRefusedAfterHandoff(t *testing.T) {
	for _, end := range []string{"Commit", "Rollback"} {
		t.Run(end, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.db")
			db, err := testOpen(t, path, Options{DisableAutoCheckpoint: true})
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			createNS(t, db, "t")
			putN(t, db, "t", 10, 100)

			txA, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := txA.GetNamespace("t")
			require.NoError(t, err)
			require.NoError(t, txA.Put(ns, closeRescueKey(100), []byte("a")))

			var (
				fired               bool
				bBegin, bPut, bEnd  error
				gateClosed, timeout bool
				closed              = make(chan error, 1)
			)
			testWriterLocksReleasedHook = func() {
				if fired {
					return
				}
				fired = true
				// A has just handed the write lock on, inside the
				// deferred release of its Commit or Rollback.
				txB, err := db.BeginWrite()
				if bBegin = err; err != nil {
					return
				}
				if bPut = txB.Put(ns, closeRescueKey(200), []byte("b")); bPut != nil {
					return
				}
				go func() { closed <- db.Close() }()
				deadline := time.Now().Add(10 * time.Second)
				for !db.pager.wgate.closed() {
					if time.Now().After(deadline) {
						timeout = true
						return
					}
					time.Sleep(time.Millisecond)
				}
				gateClosed = true
				bEnd = txB.Commit()
			}
			t.Cleanup(func() { testWriterLocksReleasedHook = nil })

			if end == "Commit" {
				require.NoError(t, txA.Commit())
			} else {
				require.NoError(t, txA.Rollback())
			}
			testWriterLocksReleasedHook = nil
			require.True(t, fired, "the hook did not fire")
			require.NoError(t, bBegin)
			require.NoError(t, bPut)
			require.False(t, timeout, "Close did not close the gate")
			require.True(t, gateClosed)
			require.ErrorIs(t, bEnd, ErrClosed, "writer B committed after Close closed the gate")
			require.NoError(t, <-closed)

			db, err = testOpen(t, path, Options{})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer rtx.Rollback()
			rns, err := rtx.GetNamespace("t")
			require.NoError(t, err)
			hasA, err := rtx.Has(rns, closeRescueKey(100))
			require.NoError(t, err)
			require.Equal(t, end == "Commit", hasA, "writer A's outcome")
			hasB, err := rtx.Has(rns, closeRescueKey(200))
			require.NoError(t, err)
			require.False(t, hasB, "writer B's write was published after Close closed the gate")
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// Close waits for a Commit in flight to its end, the unwind of a panic
// included. The panic strikes after the commit is published, with the pager
// still in the writer state and writerOpMu released by the unwinding: a
// forced rollback there would rewind a commit other connections have seen.
func TestClose_WaitsForCommitThatPanicsAfterPublish(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.db")
	db, err := testOpen(t, path, Options{DisableAutoCheckpoint: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createNS(t, db, "t")
	putN(t, db, "t", 10, 100)

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, closeRescueKey(100), []byte("committed")))

	var closed chan error
	testCommitPostPublishHook = func() {
		testCommitPostPublishHook = nil
		closed = closeFromCall(t, db)
		panic("after publish")
	}
	t.Cleanup(func() { testCommitPostPublishHook = nil })
	func() {
		defer func() { require.Equal(t, "after publish", recover()) }()
		_ = tx.Commit()
	}()
	require.NoError(t, <-closed)

	db, err = testOpen(t, path, Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.Equal(t, 11, countKeys(t, db, "t"), "the published commit was rewound")
	require.NoError(t, db.IntegrityCheck())
}

// A write error can end the transaction's hold on the pager before Close
// comes: the pager's error cleanup leaves it open, with nothing for the
// rescue to roll back and no closeInvalidated set. The Commit after Close
// still reports the close: the gate refuses it, whatever state the pager
// was left in.
func TestClose_CommitAfterFailedSpillAndClose(t *testing.T) {
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{})
	require.NoError(t, err)
	createNS(t, db, "t")
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, closeRescueKey(1), []byte("x")))
	db.pager.pagerError(errors.New("injected commit failure"))

	require.NoError(t, db.Close())
	require.ErrorIs(t, tx.Commit(), ErrClosed)
}

// A backup's destination holds a write transaction that the backup writes
// through, in Step and in the updates the source's commits send it: both
// are calls of that transaction, which a Close of the destination waits
// for. The Close comes while the backup holds a destination page it has
// fetched and not yet written.
func TestClose_WaitsForBackupWritingDestination(t *testing.T) {
	seed := func(t *testing.T, src *DB) *Namespace {
		ns, err := src.GetNamespace("data")
		require.NoError(t, err)
		stx, err := src.BeginWrite()
		require.NoError(t, err)
		for i := 0; i < 200; i++ {
			require.NoError(t, stx.Put(ns, closeRescueKey(i), make([]byte, 300)))
		}
		require.NoError(t, stx.Commit())
		require.NoError(t, src.Checkpoint(CheckpointFull))
		return ns
	}
	// closeAtFetch closes dst from inside the next onePage.
	closeAtFetch := func(t *testing.T, dst *DB) (closed func() chan error) {
		var ch chan error
		testBackupPageFetchedHook = func() {
			testBackupPageFetchedHook = nil
			ch = closeFromCall(t, dst)
		}
		t.Cleanup(func() { testBackupPageFetchedHook = nil })
		return func() chan error { return ch }
	}

	t.Run("Step", func(t *testing.T) {
		src, dst := backupPair(t)
		seed(t, src)
		b, err := dst.BackupInit(src)
		require.NoError(t, err)
		closed := closeAtFetch(t, dst)
		// The Step in flight runs to its end on the pages it holds.
		require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
		require.NotNil(t, closed(), "the hook did not fire")
		require.NoError(t, <-closed())
		// The copy is not committed: the destination was closed under it.
		require.ErrorIs(t, b.Finish(), ErrClosed)
	})

	t.Run("update", func(t *testing.T) {
		src, dst := backupPair(t)
		ns := seed(t, src)
		b, err := dst.BackupInit(src)
		require.NoError(t, err)
		require.NoError(t, b.Step(context.Background(), int(src.DatabaseSize()-1)))

		closed := closeAtFetch(t, dst)
		stx, err := src.BeginWrite()
		require.NoError(t, err)
		require.NoError(t, stx.Put(ns, closeRescueKey(0), []byte("updated")))
		require.NoError(t, stx.Commit())
		require.NotNil(t, closed(), "the commit sent the backup no page")
		require.NoError(t, <-closed())

		require.ErrorIs(t, b.Step(context.Background(), -1), ErrClosed)
		require.ErrorIs(t, b.Finish(), ErrClosed)
	})

	t.Run("update after the destination closed", func(t *testing.T) {
		src, dst := backupPair(t)
		ns := seed(t, src)
		b, err := dst.BackupInit(src)
		require.NoError(t, err)
		require.NoError(t, b.Step(context.Background(), int(src.DatabaseSize()-1)))
		require.NoError(t, dst.Close())

		stx, err := src.BeginWrite()
		require.NoError(t, err)
		require.NoError(t, stx.Put(ns, closeRescueKey(0), []byte("updated")))
		require.NoError(t, stx.Commit())
		require.ErrorIs(t, b.Finish(), ErrClosed)
	})
}

// slabFree reports whether buf's slab slot is on the slab's free list.
func slabFree(buf []byte) bool {
	globalPageSlab.mu.Lock()
	defer globalPageSlab.mu.Unlock()
	for _, f := range globalPageSlab.freeList {
		if &f[0] == &buf[0] {
			return true
		}
	}
	return false
}

// A key or a value a cursor returned is a slice of the leaf the cursor pins,
// valid until the cursor's next move. Close ends the write transaction
// between two calls of it, with such a slice in its goroutine's hands: the
// leaf's buffer stays out of the allocator until the cursor moves or is
// closed, and everything else in the writer cache goes back at once.
func TestClose_KeepsBackTheLeavesCursorsLent(t *testing.T) {
	const slabPages = 512
	for _, mode := range []struct {
		name string
		slab bool
	}{
		{"slab", true},
		{"pool", false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			opts := Options{CacheSize: 64}
			if mode.slab {
				globalPageSlab.Reset()
				globalPageSlab.Init(4096, slabPages)
				defer globalPageSlab.Reset()
				opts.UsePageSlab = true
			}
			dir := t.TempDir()
			db, err := testOpen(t, filepath.Join(dir, "a.db"), opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			createNS(t, db, "t")
			putN(t, db, "t", 200, 500)

			tx, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := tx.GetNamespace("t")
			require.NoError(t, err)
			// Two cursors on one leaf, a third on another.
			c1, c2, c3 := tx.NewCursor(ns), tx.NewCursor(ns), tx.NewCursor(ns)
			require.NoError(t, c1.First())
			require.NoError(t, c2.First())
			require.NoError(t, c3.Last())
			key, err := c1.Key()
			require.NoError(t, err)
			val, err := c3.Value()
			require.NoError(t, err)
			wantKey, wantVal := bytes.Clone(key), bytes.Clone(val)
			firstLeaf := c1.stack[len(c1.stack)-1].pg
			lastLeaf := c3.stack[len(c3.stack)-1].pg
			require.Same(t, firstLeaf, c2.stack[len(c2.stack)-1].pg)
			require.NotSame(t, firstLeaf, lastLeaf)
			firstBuf, lastBuf := firstLeaf.data, lastLeaf.data
			// Unpinned pages are in the cache too.
			require.Greater(t, db.pager.writerCache.nPage, 2)

			p := db.pager
			require.NoError(t, db.Close())

			if mode.slab {
				require.Len(t, p.lent, 2)
				require.False(t, slabFree(firstBuf), "a lent leaf went back to the slab")
				require.False(t, slabFree(lastBuf), "a lent leaf went back to the slab")
				globalPageSlab.mu.Lock()
				free := len(globalPageSlab.freeList)
				globalPageSlab.mu.Unlock()
				require.Equal(t, slabPages-2, free, "only the lent leaves stay out of the slab")
			} else {
				require.Nil(t, p.lent)
			}
			// The closed pager keeps nothing of the cache and no cursor.
			require.Zero(t, p.writerCache.nPage)
			require.Empty(t, p.writerCache.pFree)
			require.Nil(t, p.cursors)
			require.Nil(t, c1.nextCursor)
			require.Nil(t, c2.nextCursor)
			require.Nil(t, c3.nextCursor)

			// Another database takes every buffer the allocator will give
			// and writes it: the lent slices keep their content. A plain
			// Open: testOpen resets the pool, and with it a buffer the
			// teardown would have wrongly given back.
			other, err := Open(filepath.Join(dir, "b.db"), Options{CacheSize: slabPages * 2, UsePageSlab: mode.slab})
			require.NoError(t, err)
			createNS(t, other, "t")
			otx, err := other.BeginWrite()
			require.NoError(t, err)
			ons, err := otx.GetNamespace("t")
			require.NoError(t, err)
			for i := 0; i < 2000; i++ {
				require.NoError(t, otx.Put(ons, closeRescueKey(i), bytes.Repeat([]byte{0x5A}, 1500)))
			}
			require.Equal(t, wantKey, key, "the key a cursor lent was overwritten")
			require.Equal(t, wantVal, val, "the value a cursor lent was overwritten")
			require.NoError(t, otx.Rollback())
			require.NoError(t, other.Close())

			// A read does not end the loan; a move or a Close does, and the
			// last cursor on a leaf returns its slot.
			_, err = c1.Value()
			require.ErrorIs(t, err, ErrClosed)
			require.Equal(t, wantKey, key)
			require.ErrorIs(t, c1.Next(), ErrClosed)
			require.False(t, c1.Valid())
			if mode.slab {
				require.False(t, slabFree(firstBuf), "the leaf went back with a cursor still on it")
			}
			c2.Close()
			c3.Close()
			c1.Close()
			if mode.slab {
				require.Empty(t, p.lent)
				require.True(t, slabFree(firstBuf))
				require.True(t, slabFree(lastBuf))
				globalPageSlab.mu.Lock()
				free := len(globalPageSlab.freeList)
				globalPageSlab.mu.Unlock()
				require.Equal(t, slabPages, free, "a slot was lost")
			}

			// Cursors made after the close stay off the pager's list, used
			// and closed or not.
			for i := 0; i < 3; i++ {
				late := tx.NewCursor(ns)
				require.False(t, late.linked)
				require.ErrorIs(t, late.First(), ErrClosed)
				late.Close()
			}
			require.Nil(t, p.cursors)
			_, err = tx.DatabaseSize()
			require.ErrorIs(t, err, ErrClosed)
			_, err = tx.FreelistCount()
			require.ErrorIs(t, err, ErrClosed)
			require.NoError(t, tx.Rollback())
		})
	}
}

// The pager's close releases what the transaction Close ended still holds
// beside the cache: the page images of its savepoints, as sqlite3PagerClose
// releases them (pager_unlock, releaseAllSavepoints, pager.c:1850; asserted
// at 4228), and the page list of the last commit, through which a leaf a
// cursor pins stayed reachable from the closed handle after the cursor.
func TestClose_ReleasesSavepointsAndCommitPageList(t *testing.T) {
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createNS(t, db, "t")
	putN(t, db, "t", 50, 300)

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	sp, err := tx.Savepoint()
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, closeRescueKey(1), []byte("x")))
	cur := tx.NewCursor(ns)
	require.NoError(t, cur.Last())
	p := db.pager
	require.NotEmpty(t, p.savepoints[sp].pages)
	require.Contains(t, p.dirtyBuf, cur.stack[len(cur.stack)-1].pg,
		"the last commit's page list does not hold the leaf the cursor pins")

	require.NoError(t, db.Close())
	require.True(t, p.savepoints == nil, "the savepoints outlive the pager's close")
	require.True(t, p.dirtyBuf == nil, "the last commit's page list outlives the pager's close")
	cur.Close()
	require.NoError(t, tx.Rollback())
}

// A move that Close refused before it disposed of the cache ends the
// cursor's pin there: Close keeps nothing back for it.
func TestClose_CursorAbandonedBeforeCacheDisposal(t *testing.T) {
	globalPageSlab.Reset()
	globalPageSlab.Init(4096, 256)
	defer globalPageSlab.Reset()
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{UsePageSlab: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createNS(t, db, "t")
	putN(t, db, "t", 50, 500)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	cur := tx.NewCursor(ns)
	require.NoError(t, cur.First())

	drained, release := holdCloseAtDrain(t)
	closed := make(chan error, 1)
	p := db.pager
	go func() { closed <- db.Close() }()
	<-drained
	require.ErrorIs(t, cur.Next(), ErrClosed)
	release()
	require.NoError(t, <-closed)
	require.Empty(t, p.lent)
	globalPageSlab.mu.Lock()
	free := len(globalPageSlab.freeList)
	globalPageSlab.mu.Unlock()
	require.Equal(t, 256, free, "a slot was lost")
	cur.Close()
}

// Key and Value of a cursor that stands on its leaf read that leaf and
// nothing else, so they run outside the gate, and Close does not wait for
// them. Close comes while a goroutine does nothing but read the entry: the
// reads see the entry or ErrClosed, never another page's bytes, and under
// the race detector nothing Close does conflicts with them. A hook on the
// gated path (testGatedPinnedLeafHook) checks that the reads made while the
// gate is open are the ones outside it: only a read that finds the gate
// closed may take it, and is refused there.
func TestClose_DuringKeyAndValueOfPinnedLeaf(t *testing.T) {
	for _, mode := range []struct {
		name string
		slab bool
	}{
		{"slab", true},
		{"pool", false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			opts := Options{CacheSize: 64, InMemory: true}
			if mode.slab {
				globalPageSlab.Reset()
				globalPageSlab.Init(4096, 512)
				defer globalPageSlab.Reset()
				opts.UsePageSlab = true
			}
			iters := 200
			if testing.Short() {
				iters = 20
			}
			t.Cleanup(func() { testGatedPinnedLeafHook = nil })
			for it := 0; it < iters; it++ {
				db, err := testOpen(t, "", opts)
				require.NoError(t, err)
				createNS(t, db, "t")
				putTagged(t, db, 1, 50, 0xA1)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)
				cur := tx.NewCursor(ns)
				require.NoError(t, cur.First())
				var gatedOpen atomic.Int32
				testGatedPinnedLeafHook = func(c *Cursor, _ int) {
					if c == cur && !db.pager.wgate.closed() {
						gatedOpen.Add(1)
					}
				}
				wantKey := closeRescueKey(1)
				wantVal := taggedValue(wantKey, 0xA1)

				var (
					started = make(chan struct{})
					done    = make(chan struct{})
					bad     atomic.Value
					reads   int
				)
				go func() {
					defer close(done)
					for i := 0; ; i++ {
						if i == 100 {
							close(started)
						}
						k, kerr := cur.Key()
						v, verr := cur.Value()
						if kerr != nil || verr != nil {
							if !errors.Is(kerr, ErrClosed) && kerr != nil || !errors.Is(verr, ErrClosed) && verr != nil {
								bad.Store(fmt.Sprintf("Key: %v, Value: %v", kerr, verr))
							}
							break
						}
						if !bytes.Equal(k, wantKey) || !bytes.Equal(v, wantVal) {
							bad.Store("a read returned another entry's bytes")
							break
						}
						reads++
					}
					// A slice in hand stays the entry until the cursor moves.
					k, kerr := cur.Key()
					if kerr == nil && !bytes.Equal(k, wantKey) {
						bad.Store("a read after Close returned another entry's bytes")
					}
					cur.Close()
				}()
				select {
				case <-started:
				case <-done:
				}
				require.NoError(t, db.Close())
				// Another database takes what the first gave back (a plain
				// Open: testOpen resets the pool), with other keys and values.
				other, err := Open("", opts)
				require.NoError(t, err)
				createNS(t, other, "t")
				putTagged(t, other, 1001, 50, 0xB2)
				require.NoError(t, other.Close())
				<-done
				testGatedPinnedLeafHook = nil
				require.Nil(t, bad.Load())
				require.NotZero(t, reads)
				require.Zero(t, gatedOpen.Load(), "a Key or a Value of the cursor on its leaf took the writer gate while it was open")
				require.NoError(t, tx.Rollback())
			}
		})
	}
}

// The reads and in-leaf steps of a positioned writer cursor run outside the
// gate; a call that needs more than the pinned leaf takes it. The hook on
// the gated path (testGatedPinnedLeafHook) records every call of the cursor
// that takes the gate: none while the cursor reads entries and steps within
// a leaf, one for a step off the leaf in each direction, and one for an
// AppendValue of a value with an overflow chain.
func TestWriterGate_PinnedLeafCallsStayOutside(t *testing.T) {
	db, err := testOpen(t, "", Options{CacheSize: 64, InMemory: true})
	require.NoError(t, err)
	defer db.Close()
	createNS(t, db, "t")
	putN(t, db, "t", 100, 300)
	big := bytes.Repeat([]byte{0x5A}, 6000)
	bigKey := closeRescueKey(1000)
	{
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := tx.GetNamespace("t")
		require.NoError(t, err)
		require.NoError(t, tx.Put(ns, bigKey, big))
		require.NoError(t, tx.Commit())
	}

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer tx.Rollback()
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	cur := tx.NewCursor(ns)
	defer cur.Close()
	require.NoError(t, cur.First())

	var gated []int
	testGatedPinnedLeafHook = func(c *Cursor, step int) {
		if c == cur {
			gated = append(gated, step)
		}
	}
	defer func() { testGatedPinnedLeafHook = nil }()
	leaf := func() (idx, n int) {
		f := cur.stack[len(cur.stack)-1]
		return f.cellIdx, int(f.pg.header.cellCount)
	}

	// Within the first leaf: read every entry and step to the last, then
	// one back and forth again.
	idx, n := leaf()
	require.Zero(t, idx)
	require.Greater(t, n, 2)
	var buf []byte
	for i := 0; i < n; i++ {
		_, err = cur.Key()
		require.NoError(t, err)
		_, err = cur.Value()
		require.NoError(t, err)
		buf, err = cur.AppendValue(buf[:0])
		require.NoError(t, err)
		require.Len(t, buf, 300)
		if i < n-1 {
			require.NoError(t, cur.Next())
		}
	}
	require.NoError(t, cur.Previous())
	require.NoError(t, cur.Next())
	idx, _ = leaf()
	require.Equal(t, n-1, idx)
	require.Empty(t, gated, "a read or an in-leaf step of the cursor took the gate")

	// Off the leaf, forward and back.
	require.NoError(t, cur.Next())
	idx, _ = leaf()
	require.Zero(t, idx)
	require.Equal(t, []int{1}, gated)
	require.NoError(t, cur.Previous())
	idx, _ = leaf()
	require.Equal(t, n-1, idx)
	require.Equal(t, []int{1, -1}, gated)

	// A value with an overflow chain is read through the gate.
	require.NoError(t, cur.SeekExact(bigKey))
	gated = nil
	buf, err = cur.AppendValue(buf[:0])
	require.NoError(t, err)
	require.Equal(t, big, buf)
	require.Equal(t, []int{0}, gated)
}

// Close comes while a goroutine steps through the tree with Next or
// Previous and reads every entry with Key and AppendValue, most of them
// outside the gate: each read sees the entry the scan has reached or
// ErrClosed, under the race detector nothing Close does conflicts with
// them, and in slab mode no slot is lost once the cursor is closed. The
// hook on the gated path (testGatedPinnedLeafHook) checks that no call that
// could stay on the pinned leaf took the gate while it was open.
func TestClose_DuringInLeafStepsAndAppendValue(t *testing.T) {
	const rows = 120
	for _, mode := range []struct {
		name string
		slab bool
	}{
		{"slab", true},
		{"pool", false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			const slabPages = 512
			opts := Options{CacheSize: 64, InMemory: true}
			if mode.slab {
				globalPageSlab.Reset()
				globalPageSlab.Init(4096, slabPages)
				defer globalPageSlab.Reset()
				opts.UsePageSlab = true
			}
			iters := 100
			if testing.Short() {
				iters = 20
			}
			t.Cleanup(func() { testGatedPinnedLeafHook = nil })
			for it := 0; it < iters; it++ {
				db, err := testOpen(t, "", opts)
				require.NoError(t, err)
				createNS(t, db, "t")
				putTagged(t, db, 1, rows, 0xA1)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)

				// The scan runs forward from the first entry or back from
				// the last, and wraps: its i-th read is of key 1+i%rows
				// forward and rows-i%rows back.
				back := it%2 == 1
				wantKey := func(i int) []byte {
					if back {
						return closeRescueKey(rows - i%rows)
					}
					return closeRescueKey(1 + i%rows)
				}
				cur := tx.NewCursor(ns)
				if back {
					require.NoError(t, cur.Last())
				} else {
					require.NoError(t, cur.First())
				}

				// While the gate is open the cursor stands on an entry, and
				// every value is on its leaf: a read, or a step with room on
				// the leaf, needs nothing but the leaf.
				p := db.pager
				var gatedOpen atomic.Int32
				testGatedPinnedLeafHook = func(c *Cursor, step int) {
					if c != cur || p.wgate.closed() || len(c.stack) == 0 {
						return
					}
					f := c.stack[len(c.stack)-1]
					if step == 0 || step > 0 && f.cellIdx+1 < int(f.pg.header.cellCount) || step < 0 && f.cellIdx > 0 {
						gatedOpen.Add(1)
					}
				}

				var (
					started = make(chan struct{})
					done    = make(chan struct{})
					bad     atomic.Value
					reads   int
				)
				go func() {
					defer close(done)
					var buf []byte
					for i := 0; ; i++ {
						if i == 100 {
							close(started)
						}
						k, err := cur.Key()
						if err == nil {
							buf, err = cur.AppendValue(buf[:0])
						}
						if err == nil {
							want := wantKey(i)
							if !bytes.Equal(k, want) {
								bad.Store(fmt.Sprintf("read %d: key %x, want %x", i, k, want))
								break
							}
							if !bytes.Equal(buf, taggedValue(want, 0xA1)) {
								bad.Store(fmt.Sprintf("read %d: the value of key %x is not its own", i, want))
								break
							}
							reads++
							if back {
								err = cur.Previous()
							} else {
								err = cur.Next()
							}
						}
						if err == nil && !cur.Valid() {
							if back {
								err = cur.Last()
							} else {
								err = cur.First()
							}
						}
						if err != nil {
							if !errors.Is(err, ErrClosed) {
								bad.Store(fmt.Sprintf("read %d: %v", i, err))
							}
							break
						}
					}
					cur.Close()
				}()
				select {
				case <-started:
				case <-done:
				}
				require.NoError(t, db.Close())
				// Another database takes what the first gave back (a plain
				// Open: testOpen resets the pool), with other keys and values.
				other, err := Open("", opts)
				require.NoError(t, err)
				createNS(t, other, "t")
				putTagged(t, other, 1001, rows, 0xB2)
				require.NoError(t, other.Close())
				<-done
				testGatedPinnedLeafHook = nil
				require.Nil(t, bad.Load())
				require.NotZero(t, reads)
				require.Zero(t, gatedOpen.Load(), "a call of the cursor that could stay on its leaf took the writer gate while it was open")
				if mode.slab {
					require.Empty(t, p.lent)
					globalPageSlab.mu.Lock()
					free := len(globalPageSlab.freeList)
					globalPageSlab.mu.Unlock()
					require.Equal(t, slabPages, free, "a slot was lost")
				}
				require.NoError(t, tx.Rollback())
			}
		})
	}
}

// putTagged puts n entries into namespace "t", with the keys first,
// first+1, ... (closeRescueKey) and the values taggedValue gives them.
func putTagged(t *testing.T, db *DB, first, n int, tag byte) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	for i := first; i < first+n; i++ {
		k := closeRescueKey(i)
		require.NoError(t, tx.Put(ns, k, taggedValue(k, tag)))
	}
	require.NoError(t, tx.Commit())
}

// taggedValue is 300 bytes of a 4-byte key and a tag, over and over.
func taggedValue(key []byte, tag byte) []byte {
	return bytes.Repeat(append(bytes.Clone(key), tag), 60)
}

// Cursor.Key of a write transaction's cursor takes the gate when the key
// itself spills, since its overflow chain is read through the pager, and
// stays on the pinned leaf for a local key whose value spills.
func TestWriterGate_KeyGatedOnlyForSpilledKey(t *testing.T) {
	db, err := testOpen(t, "", Options{CacheSize: 64, InMemory: true})
	require.NoError(t, err)
	defer db.Close()
	createNS(t, db, "t")
	putN(t, db, "t", 100, 300)
	bigVal := bytes.Repeat([]byte{0x5A}, 6000)
	localKey := closeRescueKey(1000)
	bigKey := append([]byte("zz"), bytes.Repeat([]byte{0x41}, 6000)...)
	{
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := tx.GetNamespace("t")
		require.NoError(t, err)
		require.NoError(t, tx.Put(ns, localKey, bigVal))
		require.NoError(t, tx.Put(ns, bigKey, []byte("v")))
		require.NoError(t, tx.Commit())
	}

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer tx.Rollback()
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	cur := tx.NewCursor(ns)
	defer cur.Close()

	var gated []int
	testGatedPinnedLeafHook = func(c *Cursor, step int) {
		if c == cur {
			gated = append(gated, step)
		}
	}
	defer func() { testGatedPinnedLeafHook = nil }()

	require.NoError(t, cur.SeekExact(localKey))
	gated = nil
	k, err := cur.Key()
	require.NoError(t, err)
	require.Equal(t, localKey, k)
	require.Empty(t, gated, "Key of a local key took the gate")

	require.NoError(t, cur.SeekExact(bigKey))
	gated = nil
	k, err = cur.Key()
	require.NoError(t, err)
	require.Equal(t, bigKey, k)
	require.Equal(t, []int{0}, gated, "Key of a spilled key did not take the gate")
	v, err := cur.Value()
	require.NoError(t, err)
	require.Equal(t, []byte("v"), v)
}
