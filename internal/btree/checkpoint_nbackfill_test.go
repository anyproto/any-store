//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// regionHookShm calls hook with the name of the function that asks for a
// region, before the region is returned. It changes nothing else.
type regionHookShm struct {
	shm
	hook func(caller string)
}

func (s *regionHookShm) region(i int, create bool) ([]byte, error) {
	if s.hook != nil {
		pc := make([]uintptr, 1)
		runtime.Callers(2, pc)
		f, _ := runtime.CallersFrames(pc).Next()
		s.hook(f.Function[strings.LastIndexByte(f.Function, '.')+1:])
	}
	return s.shm.region(i, create)
}

// A checkpoint publishes the frontier it copies to, as walCheckpoint stores
// its local mxSafeFrame (wal.c:2268, 2331), whatever begins beside it: until
// the store the shared counter has its old value, and a transaction that
// begins there reads that one. The hook runs the begin where the checkpoint is
// about to store, in the function named by store.
func TestCheckpoint_PublishesItsOwnNBackfill(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  CheckpointMode
		store string
		begin func(db *DB) (interface{ Rollback() error }, error)
	}{
		{"read begin", CheckpointFull, "shmWriteNBackfill", func(db *DB) (interface{ Rollback() error }, error) { return db.BeginRead() }},
		// PASSIVE: the modes above it hold the write lock.
		{"write begin", CheckpointPassive, "shmWriteNBackfill", func(db *DB) (interface{ Rollback() error }, error) { return db.BeginWrite() }},
		{"write begin, attempted", CheckpointPassive, "shmWriteNBackfillAttempted", func(db *DB) (interface{ Rollback() error }, error) { return db.BeginWrite() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openRestartDB(t, restartModes[0])
			restartPut(t, db, 0, 60, 1)
			wi := db.pager.wal.index
			mxFrame := wi.mxCommitFrame.LoadLocal()
			require.NotZero(t, mxFrame)

			s := &regionHookShm{shm: wi.shm}
			wi.shm = s
			began := false
			s.hook = func(caller string) {
				if caller != tc.store {
					return
				}
				s.hook = nil
				require.Zero(t, wi.shmNBackfill(), "setup: the counter is not stored yet")
				if tc.store == "shmWriteNBackfillAttempted" {
					require.Zero(t, shmNBackfillAttemptedForTest(wi), "setup: the counter is not stored yet")
				}
				tx, err := tc.begin(db)
				require.NoError(t, err)
				require.NoError(t, tx.Rollback())
				began = true
			}
			err := db.Checkpoint(tc.mode)
			require.True(t, began, "setup: a transaction began before the store")
			require.NoError(t, err, "every frame was copied")
			require.Equal(t, mxFrame, wi.shmNBackfill())
			require.Equal(t, mxFrame, shmNBackfillAttemptedForTest(wi))
			restartCheck(t, db, 0, 60, 1)
		})
	}
}

// What a recovery publishes in the checkpoint counters is walIndexRecover's:
// nothing backfilled, and all of the log perhaps (wal.c:1573-1574). A reset
// of the log publishes zeros (wal.c:2155-2156).
func TestCheckpointCounters_AfterRecoveryAndReset(t *testing.T) {
	db, _ := openRestartDB(t, restartModes[0])
	restartPut(t, db, 0, 60, 1)
	wi := db.pager.wal.index
	require.NoError(t, db.Checkpoint(CheckpointFull))
	first := wi.mxCommitFrame.LoadLocal()

	// A reader in the log keeps the next commit from starting it over.
	require.NoError(t, wi.lock(lockRead0+1, lockShared))
	restartPut(t, db, 60, 70, 2)
	require.NoError(t, wi.unlock(lockRead0+1, lockShared))
	mxFrame := wi.mxCommitFrame.LoadLocal()
	require.Greater(t, mxFrame, first, "setup: the commit went to the same log")
	require.Equal(t, first, wi.shmNBackfill())
	require.Equal(t, first, shmNBackfillAttemptedForTest(wi))

	tearHeaderCopy(t, db)
	restartCheck(t, db, 0, 60, 1) // a read begin, which recovers
	require.Zero(t, wi.shmNBackfill())
	require.Equal(t, mxFrame, shmNBackfillAttemptedForTest(wi))

	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	require.Zero(t, wi.shmNBackfill())
	require.Zero(t, shmNBackfillAttemptedForTest(wi))
}
