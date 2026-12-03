package btree

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpen_SchemaCookieAtPinnedSnapshot(t *testing.T) {
	if !hasMmapShm {
		t.Skip("requires a shared WAL index")
	}
	path := filepath.Join(t.TempDir(), "db")
	opts := DefaultOptions()
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	counterDDL(t, db, "seed")
	before := db.LocalSchemaCookie()
	require.NoError(t, db.Close())

	// Open has pinned page 1 in the database file. The peer commits its
	// new cookie to the WAL while that snapshot is still held.
	testReadSlotClaimedHook = func() {
		testReadSlotClaimedHook = nil
		runP1Child(t, path, opts, "create:peer")
	}
	t.Cleanup(func() { testReadSlotClaimedHook = nil })
	db, err = Open(path, opts)
	require.NoError(t, err)
	defer db.Close()
	require.Nil(t, testReadSlotClaimedHook, "the peer committed during Open")
	require.Equal(t, before, db.LocalSchemaCookie(), "cookie at open")
	counterNow(t, db, before+1, []string{"peer"}, nil)
}

// The reader keeps the cookie at its frame ceiling when another transaction
// commits a schema change. A new reader sees the change.
func TestSnapshotHeaderCounters_BoundedByReaderSnapshot(t *testing.T) {
	db := tempDB(t)

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("a")
	require.NoError(t, err)
	tx.MarkDataChanged()
	tx.MarkSchemaChanged()
	require.NoError(t, tx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	baseSC := rtx.DiskSchemaCookie()

	// Commit more DDL while the reader is open.
	tx, err = db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("b")
	require.NoError(t, err)
	tx.MarkDataChanged()
	tx.MarkSchemaChanged()
	require.NoError(t, tx.Commit())

	_, sc, err := rtx.SnapshotHeaderCounters()
	require.NoError(t, err)
	assert.Equal(t, baseSC, sc, "snapshot counters must not see a post-begin commit")

	assert.Equal(t, baseSC, rtx.DiskSchemaCookie())
	assert.Equal(t, baseSC+1, counterCookie(t, db), "a new snapshot sees the schema change")

	require.NoError(t, rtx.Rollback())
}

// SnapshotHeaderCounters must be bounded on the MIN side by the reader's
// begin-captured floor, not the live checkpoint frontier: a slot-0 reader
// (WAL fully backfilled at begin, minFrame = maxFrame+1) that survives a WAL
// restart must not admit new-generation frame numbers that recycle below its
// old maxFrame. A regression to liveMinFrame returns post-restart counters.
func TestSnapshotHeaderCounters_ImmuneToWALRestart(t *testing.T) {
	db := tempDB(t)

	// Build a WAL noticeably longer than the post-restart one so recycled
	// frame numbers land below the old maxFrame.
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("a")
	require.NoError(t, err)
	val := make([]byte, 1024)
	for i := 0; i < 64; i++ {
		require.NoError(t, tx.Put(ns, fmt.Appendf(nil, "k%03d", i), val))
	}
	tx.MarkDataChanged()
	tx.MarkSchemaChanged()
	require.NoError(t, tx.Commit())

	// Backfill everything, keep the WAL: the next reader takes slot 0.
	require.NoError(t, db.Checkpoint(CheckpointFull))

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	require.Equal(t, 0, rtx.walSlot,
		"precondition: reader must hold a slot-0 snapshot (empty WAL range)")
	baseFCC := rtx.snapFileChangeCounter
	baseSC := rtx.DiskSchemaCookie()

	// Restart the WAL under the held reader (the reset waits only on slots
	// 1-4; slot 0 does not block it), then recycle low frame numbers.
	require.NoError(t, db.Checkpoint(CheckpointRestart))
	tx, err = db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("b")
	require.NoError(t, err)
	tx.MarkDataChanged()
	tx.MarkSchemaChanged()
	require.NoError(t, tx.Commit())

	fcc, sc, err := rtx.SnapshotHeaderCounters()
	require.NoError(t, err)
	assert.Equal(t, baseSC, sc, "slot-0 snapshot must not see post-restart schema cookie")
	assert.Equal(t, baseFCC, fcc, "slot-0 snapshot must not see post-restart change counter")

	require.NoError(t, rtx.Rollback())
}
