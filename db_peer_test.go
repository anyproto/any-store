//go:build (linux || darwin) && (amd64 || arm64)

package anystore

// What a commit stores for the collections on the writer's dirty list
// beside another process that commits to the same file. The peer is a real
// process (re-exec, see changePeer).

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// A sketch left dirty by a rolled-back transaction is not this
// transaction's to store. Another process changed the schema, so the begin
// could not rebase the collection (its handle is unverified); a reader
// verifies it while the write transaction is open; the transaction writes
// elsewhere and commits. The stored row of the collection stays the peer's.
func TestWriteTx_CommitStoresNoSketchOfAnEarlierTx(t *testing.T) {
	if changePeer(t) {
		return
	}
	ctx := context.Background()
	d, path := openSketchDB(t)
	coll, err := d.OpenCollection(ctx, "c")
	require.NoError(t, err)
	other, err := d.CreateCollection(ctx, "other")
	require.NoError(t, err)
	require.Equal(t, uint64(50), sketchDocCount(t, coll))

	wtx, err := d.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":100,"a":3}`)))
	require.NoError(t, wtx.Rollback()) // c's live sketch: 51, dirty

	runChangePeer(t, path, changePeerBulkEnv+"=1") // 100 documents into c, and a schema change

	wtx, err = d.WriteTx(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(150), sketchDocCount(t, coll), "a reader verifies the handle and loads the peer's row")
	require.NoError(t, other.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":1}`)))
	require.NoError(t, wtx.Commit())

	require.Equal(t, uint64(150), storedSketch(t, d, coll).DocCount, "the peer's row")
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":100,"a":3}`)))
	require.Equal(t, uint64(151), storedSketch(t, d, coll).DocCount)
	require.Equal(t, uint64(151), sketchDocCount(t, coll))
}

const openPeerEnv = "ANYSTORE_TEST_OPEN_PEER_PATH"

// TestOpenPeerChild is the opener process of TestOpen_BesidePeerWriteTransaction:
// it opens the database, counts a collection, reports and exits.
func TestOpenPeerChild(t *testing.T) {
	path := os.Getenv(openPeerEnv)
	if path == "" {
		t.Skip("child of TestOpen_BesidePeerWriteTransaction")
	}
	ctx := context.Background()
	db, err := Open(ctx, path, nil)
	if err != nil {
		fmt.Printf("\nOPEN-PEER err %v\n", err)
		os.Exit(0)
	}
	coll, err := db.OpenCollection(ctx, "c")
	require.NoError(t, err)
	n, err := coll.Count(ctx)
	require.NoError(t, err)
	fmt.Printf("\nOPEN-PEER ok docs=%d\n", n)
	os.Exit(0) // no Close: its checkpoint would wait for the parent's write transaction
}

// TestOpen_BesidePeerWriteTransaction: another process is inside a write
// transaction. Opening the database takes no write transaction when there
// is nothing to create in it, so it does not wait for that one to end, and
// reads the committed state.
func TestOpen_BesidePeerWriteTransaction(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	coll, err := db.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`), anyenc.MustParseJson(`{"id":2}`)))

	wtx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":3}`)))

	cmd := exec.Command(os.Args[0], "-test.run=^TestOpenPeerChild$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), openPeerEnv+"="+path)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the opener process failed:\n%s", out)
	var report string
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "OPEN-PEER ") {
			report = line
		}
	}
	require.Equal(t, "OPEN-PEER ok docs=2", report, "an open while a peer holds a write transaction:\n%s", out)

	require.NoError(t, wtx.Commit())
	n, err := coll.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
}

// Another process finishes the index-format upgrade after this open has
// read the catalog, and then holds the write lock for something else. This
// open's rebuild cannot begin, but there is nothing left to rebuild: it
// reads the settled record again and succeeds, where the busy error would
// have reported work that is done.
func TestOpen_UpgradeFinishedByBusyPeer(t *testing.T) {
	if changePeer(t) {
		return
	}
	dir := legacyFixture(t)
	path := filepath.Join(dir, "any-store-test.db")
	stop := filepath.Join(t.TempDir(), "stop")

	testHookAfterBtreeOpen = func(bdb *btree.DB) {
		bdb.TestSeam().SetBusyTimeout(100 * time.Millisecond)
	}
	defer func() { testHookAfterBtreeOpen = nil }()
	var peer *exec.Cmd
	var peerOut bytes.Buffer
	btree.SetTestBeforeBeginWriteHook(func(s btree.TestSeam) {
		if s.Path() != path || peer != nil {
			return
		}
		// This open has listed the outdated indexes and is about to
		// rebuild the first. The peer opens (and upgrades), then holds a
		// write transaction.
		peer = exec.Command(os.Args[0], "-test.run=^TestOpen_UpgradeFinishedByBusyPeer$", "-test.timeout=60s")
		peer.Env = append(os.Environ(), changePeerEnv+"="+path, changePeerHoldEnv+"="+stop)
		peer.Stdout, peer.Stderr = &peerOut, &peerOut
		require.NoError(t, peer.Start())
		for i := 0; i < 3000; i++ {
			if _, err := os.Stat(stop + ".held"); err == nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Error("the peer never held its write transaction")
	})
	defer btree.SetTestBeforeBeginWriteHook(nil)

	d, err := Open(ctx, path, nil)
	btree.SetTestBeforeBeginWriteHook(nil)
	require.NotNil(t, peer, "setup: no rebuild began a write")
	defer func() {
		_ = os.WriteFile(stop, nil, 0o644)
		require.NoError(t, peer.Wait(), "peer:\n%s", peerOut.String())
	}()
	require.NoError(t, err, "an open beside a peer that finished the upgrade and holds the write lock")
	defer func() { _ = d.Close() }()
	coll, err := d.OpenCollection(ctx, "test")
	require.NoError(t, err)
	assertRebuilt(t, coll, "sparse")
	assertRebuilt(t, coll, "dotted")
}
