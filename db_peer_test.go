//go:build (linux || darwin) && (amd64 || arm64)

package anystore

// What a commit stores for the collections on the writer's dirty list
// beside another process that commits to the same file. The peer is a real
// process (re-exec, see changePeer).

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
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

const (
	colonPeerEnv     = "ANYSTORE_TEST_COLON_PEER_DB"
	colonPeerModeEnv = "ANYSTORE_TEST_COLON_PEER_MODE"
	colonPeerReady   = "COLON-PEER holds its handles"
)

// indexedMatchesScan checks that Find(filter), planned through the range
// index, returns the documents a read of every document matches with the
// filter, and returns their ids.
func indexedMatchesScan(t *testing.T, coll Collection, index, filter string) []int {
	t.Helper()
	ctx := context.Background()
	ids := func(q Query, keep query.Filter) []int {
		it, err := q.Iter(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, it.Close()) }()
		var ids []int
		for it.Next() {
			doc, err := it.Doc()
			require.NoError(t, err)
			if keep == nil || keep.Ok(doc.Value(), nil) {
				ids = append(ids, doc.Value().GetInt("id"))
			}
		}
		require.NoError(t, it.Err())
		slices.Sort(ids)
		return ids
	}
	// Hinted: on a few documents the planner would rather scan them all.
	hint := IndexHint{IndexName: index, Boost: 1_000_000}
	explain, err := coll.Find(filter).IndexHint(hint).Explain(ctx)
	require.NoError(t, err)
	require.Contains(t, explain.Sql, "IndexScan("+index+")", "plan of %s on %q", filter, coll.Name())
	indexed := ids(coll.Find(filter).IndexHint(hint), nil)
	scanned := ids(coll.Find(nil), query.MustParseCondition(filter))
	require.Equal(t, scanned, indexed, "%s on %q: through index %q, and by a scan", filter, coll.Name(), index)
	return indexed
}

// colonPeerWrites inserts a number and an array into "A:b" and checks that
// its index "c" finds what a scan finds. The array is the first in the
// index, whose multikey record said "scalar": the second filter matches it
// with no element inside the bounds, so only wide bounds find it.
func colonPeerWrites(t *testing.T, ab Collection) {
	t.Helper()
	require.NoError(t, ab.Insert(context.Background(),
		anyenc.MustParseJson(`{"id":10,"x":-5}`),
		anyenc.MustParseJson(`{"id":11,"x":[-7,-3]}`)))
	colonPeerReads(t, ab)
}

// colonPeerReads checks what colonPeerWrites wrote, through the index.
func colonPeerReads(t *testing.T, ab Collection) {
	t.Helper()
	require.Equal(t, []int{10}, indexedMatchesScan(t, ab, "c", `{"x":-5}`))
	require.Equal(t, []int{10, 11}, indexedMatchesScan(t, ab, "c", `{"x":{"$gt":-6,"$lt":-4}}`))
}

// colonPeer is the other process of the two tests below. It opens the file
// and its handles of "A" and "A:b", index "c" included, reports, and waits
// for the parent to drop or rename "A". Then the handle of "A" is retired,
// the way a peer's drop or rename retires it (ErrCollectionClosed), and
// "A:b" goes on through the handle it has: the schema it reloads still
// has the index, the writes maintain it, and a Find through it finds what
// a scan finds. After the rename "Z" opens with A's index.
func colonPeer(t *testing.T) bool {
	path := os.Getenv(colonPeerEnv)
	if path == "" {
		return false
	}
	mode := os.Getenv(colonPeerModeEnv)
	ctx := context.Background()
	d, err := Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	a, err := d.OpenCollection(ctx, "A")
	require.NoError(t, err)
	ab, err := d.OpenCollection(ctx, "A:b")
	require.NoError(t, err)
	require.Equal(t, []int{1}, indexedMatchesScan(t, a, "a", `{"x":1}`))
	require.Empty(t, indexedMatchesScan(t, ab, "c", `{"x":-5}`))

	fmt.Println(colonPeerReady)
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	require.NoError(t, err, "the parent never released the peer")
	require.Equal(t, "go\n", line)

	_, err = a.Count(ctx)
	require.ErrorIs(t, err, ErrCollectionClosed, "the handle of %q after a peer's %s", "A", mode)
	_, err = d.OpenCollection(ctx, "A")
	require.ErrorIs(t, err, ErrCollectionNotFound)
	switch mode {
	case "drop":
	case "rename":
		z, err := d.OpenCollection(ctx, "Z")
		require.NoError(t, err)
		require.Len(t, z.GetIndexes(), 1)
		require.Equal(t, []int{1}, indexedMatchesScan(t, z, "a", `{"x":1}`))
	default:
		t.Fatalf("mode %q", mode)
	}
	colonPeerWrites(t, ab)
	return true
}

// startColonPeer starts colonPeer in another process and returns when it
// holds its handles. release lets it go on and returns when it has
// exited; a peer that fails, or does not report or end in time, fails the
// test.
func startColonPeer(t *testing.T, path, mode string) (release func()) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), colonPeerEnv+"="+path, colonPeerModeEnv+"="+mode)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	r, w, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		require.NoError(t, err)
	}
	cmd.Stdout, cmd.Stderr = w, w
	if err = cmd.Start(); err != nil {
		// No process, no reader: the three ends are this function's to close.
		_ = stdin.Close()
		_ = r.Close()
		_ = w.Close()
		require.NoError(t, err)
	}

	var (
		mu  sync.Mutex
		out strings.Builder
	)
	output := func() string {
		mu.Lock()
		defer mu.Unlock()
		return out.String()
	}
	ready, eof := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(eof)
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			mu.Lock()
			out.WriteString(sc.Text() + "\n")
			mu.Unlock()
			if sc.Text() == colonPeerReady {
				close(ready)
			}
		}
	}()
	// Whatever path the test leaves by: the peer is gone (killed when
	// release did not see it exit), the reader has read its output to the
	// end, and the pipe ends are closed. The reader ends once this
	// process's write end and the peer's are both closed.
	waited := false
	t.Cleanup(func() {
		_ = w.Close()
		_ = stdin.Close()
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		<-eof
		_ = r.Close()
	})
	require.NoError(t, w.Close())

	select {
	case <-ready:
	case <-eof:
		t.Fatalf("the peer ended before it held its handles:\n%s", output())
	case <-time.After(30 * time.Second):
		t.Fatalf("the peer did not report in time:\n%s", output())
	}
	return func() {
		t.Helper()
		_, err := io.WriteString(stdin, "go\n")
		require.NoError(t, err)
		require.NoError(t, stdin.Close())
		select {
		case <-eof:
		case <-time.After(60 * time.Second):
			t.Fatalf("the peer did not end in time:\n%s", output())
		}
		err = cmd.Wait()
		waited = true
		require.NoError(t, err, "peer failed:\n%s", output())
	}
}

// Another process holds handles of collections "A" and "A:b". This process
// drops "A" and keeps its handle of "A:b", index "c" included. The other
// process writes into "A:b" through the handle it had before the drop, and
// a Find through the index finds what a scan finds, in either process.
func TestDrop_NameBeginsAnotherCollection_PeerInsert(t *testing.T) {
	if colonPeer(t) {
		return
	}
	path := filepath.Join(t.TempDir(), "test.db")
	d, a, ab := openColonPair(t, path, false)
	defer func() { require.NoError(t, d.Close()) }()

	release := startColonPeer(t, path, "drop")
	require.NoError(t, a.Drop(ctx))
	release()

	colonPeerReads(t, ab)
}

// The same with a rename of "A" to "Z": the other process's handle of "A"
// is retired, "Z" opens there with its index, and "A:b" keeps its own.
func TestRename_NameBeginsAnotherCollection_Peer(t *testing.T) {
	if colonPeer(t) {
		return
	}
	path := filepath.Join(t.TempDir(), "test.db")
	d, a, ab := openColonPair(t, path, false)
	defer func() { require.NoError(t, d.Close()) }()

	release := startColonPeer(t, path, "rename")
	require.NoError(t, a.Rename(ctx, "Z"))
	release()

	require.Equal(t, []int{1}, indexedMatchesScan(t, a, "a", `{"x":1}`))
	colonPeerReads(t, ab)
}
