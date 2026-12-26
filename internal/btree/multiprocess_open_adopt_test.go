//go:build (linux || darwin) && (amd64 || arm64)

package btree

// A process that opens a database another process has open attaches to the
// live wal-index: it reads the header as a first read transaction does
// (walIndexReadHdr, wal.c:2654-2759), takes no lock when the header is valid
// and changes nothing in shared memory. These tests run the opener as a
// second OS process (re-exec, like multiprocess_dms_test.go); the test
// process is the live peer and inspects the shared state around the open.

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	openAdoptEnvPath     = "TEST_OPEN_ADOPT_DB_PATH"
	openAdoptEnvPageSize = "TEST_OPEN_ADOPT_PAGE_SIZE"
	openAdoptEnvRetried  = "TEST_OPEN_ADOPT_RETRIED"
	openAdoptNS          = "t1"
)

var openAdoptOpts = Options{
	PageSize:              4096,
	CacheSize:             100,
	InProcess:             false,
	DisableAutoCheckpoint: true,
}

// TestOpenAdoptChild is the opener process: it opens the database, counts
// the rows of the namespace, reports and exits without a Close, so that
// nothing but the open and one read transaction touches the shared state.
func TestOpenAdoptChild(t *testing.T) {
	path := os.Getenv(openAdoptEnvPath)
	if path == "" {
		t.Skip("child of the TestOpenAdopt_* tests")
	}
	freshPageBufferPool(t)
	opts := openAdoptOpts
	if ps := os.Getenv(openAdoptEnvPageSize); ps != "" {
		n, err := strconv.Atoi(ps)
		require.NoError(t, err)
		opts.PageSize = uint32(n)
	}
	if signal := os.Getenv(openAdoptEnvRetried); signal != "" {
		// Tell the parent when the open is in the WAL retry loop, and stay
		// in that first pause until the parent has answered (the file
		// signal+".go"), however long that takes: the retries the open has
		// left are not spent while the parent gets to it. The parent
		// answers on every way out, and this process's test timeout ends a
		// wait nobody answers.
		var once sync.Once
		testWalRetryHook = func(int) {
			once.Do(func() {
				require.NoError(t, os.WriteFile(signal, nil, 0o644))
				for {
					if _, err := os.Stat(signal + ".go"); err == nil {
						return
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
	}
	start := time.Now()
	db, err := Open(path, opts)
	elapsed := time.Since(start)
	if err != nil {
		fmt.Printf("\nOPEN-ADOPT err us=%d %v\n", elapsed.Microseconds(), err)
		os.Exit(0)
	}
	rows := countKeys(t, db, openAdoptNS)
	fmt.Printf("\nOPEN-ADOPT ok us=%d rows=%d\n", elapsed.Microseconds(), rows)
	os.Exit(0)
}

// openAdoptRun runs the opener process and returns what it reported.
func openAdoptRun(t *testing.T, path string, env ...string) (rows int, elapsed time.Duration, openErr string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestOpenAdoptChild$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(append(os.Environ(), openAdoptEnvPath+"="+path), env...)
	out, err := cmd.CombinedOutput()
	return openAdoptReport(t, out, err)
}

// openAdoptReport reads what the opener process reported from its output.
func openAdoptReport(t *testing.T, out []byte, err error) (rows int, elapsed time.Duration, openErr string) {
	t.Helper()
	require.NoError(t, err, "the opener process failed:\n%s", out)
	for _, line := range strings.Split(string(out), "\n") {
		var us int64
		if n, _ := fmt.Sscanf(line, "OPEN-ADOPT ok us=%d rows=%d", &us, &rows); n == 2 {
			return rows, time.Duration(us) * time.Microsecond, ""
		}
		if rest, ok := strings.CutPrefix(line, "OPEN-ADOPT err "); ok {
			_, _ = fmt.Sscanf(rest, "us=%d", &us)
			return 0, time.Duration(us) * time.Microsecond, rest
		}
	}
	t.Fatalf("the opener process reported nothing:\n%s", out)
	return 0, 0, ""
}

// openAdoptShared is the part of the wal-index a peer's open must leave
// alone: both header copies and the checkpoint's backfill count. The read
// marks are not in it: the opener's read transaction may claim one.
type openAdoptShared struct {
	hdr       [2 * walIndexHdrSize]byte
	nBackfill uint32
}

func openAdoptSnapshot(t *testing.T, db *DB) openAdoptShared {
	t.Helper()
	idx := db.pager.wal.index
	region, err := idx.shm.region(0, false)
	require.NoError(t, err)
	var s openAdoptShared
	copy(s.hdr[:], region[:2*walIndexHdrSize])
	s.nBackfill = idx.shmNBackfill()
	return s
}

func openAdoptPeer(t *testing.T, rows int) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := testOpen(t, path, openAdoptOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	dmsPutRange(t, db, openAdoptNS, 0, rows)
	return db, path
}

// TestOpenAdopt_DuringPeerCheckpoint: a peer holds the checkpoint lock, as it
// does for the whole of a checkpoint. An open reads the valid header and
// needs no lock; it must not fail with ErrBusy.
func TestOpenAdopt_DuringPeerCheckpoint(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	idx := db.pager.wal.index
	require.NoError(t, idx.lock(lockCheckpoint, lockExclusive))
	defer func() { _ = idx.unlock(lockCheckpoint, lockExclusive) }()
	before := openAdoptSnapshot(t, db)

	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr, "open while a peer holds the checkpoint lock")
	require.Equal(t, 20, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db))
}

// TestOpenAdopt_DuringPeerWriteTransaction: a peer is inside a write
// transaction, holding the write lock. An open does not wait for it: it
// sees the committed state, and the peer then commits over an index nobody
// rebuilt.
func TestOpenAdopt_DuringPeerWriteTransaction(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.GetNamespace(openAdoptNS)
	require.NoError(t, err)
	require.NoError(t, wtx.Put(ns, []byte("uncommitted"), bytes.Repeat([]byte{7}, 300)))
	before := openAdoptSnapshot(t, db)

	// The open returns while this process still holds the write lock: it
	// did not wait for it.
	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr, "open while a peer holds the write lock")
	require.Equal(t, 20, rows, "the opener sees the committed rows only")
	require.Equal(t, before, openAdoptSnapshot(t, db))

	wtx.MarkDataChanged()
	require.NoError(t, wtx.Commit())
	require.Equal(t, 21, countKeys(t, db, openAdoptNS))
	rows, _, openErr = openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 21, rows)
}

// TestOpenAdopt_KeepsBackfillAfterPassiveCheckpoint: the peer has
// checkpointed the whole log. An open keeps the header, its change counter
// included, and nBackfill: the next checkpoint has nothing to copy again and
// the peer's snapshot is still current.
func TestOpenAdopt_KeepsBackfillAfterPassiveCheckpoint(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	before := openAdoptSnapshot(t, db)
	hdr, valid := db.pager.wal.index.readHeader()
	require.True(t, valid)
	require.NotZero(t, hdr.mxFrame)
	require.Equal(t, hdr.mxFrame, before.nBackfill, "setup: the log is fully backfilled")

	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 20, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db))
}

// TestOpenAdopt_KeepsHeaderAfterTruncateCheckpoint: the peer's TRUNCATE
// checkpoint left an empty WAL file and a header with the database size and
// the next log's salts. An open keeps all of it.
func TestOpenAdopt_KeepsHeaderAfterTruncateCheckpoint(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	info, err := os.Stat(path + "-wal")
	require.NoError(t, err)
	require.Zero(t, info.Size(), "setup: the WAL file is truncated")
	before := openAdoptSnapshot(t, db)

	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 20, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db))

	// The peer writes the next log from the salts it published, and a
	// second opener reads it.
	dmsPutRange(t, db, openAdoptNS, 20, 30)
	rows, _, openErr = openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 30, rows)
}

// TestOpenAdopt_PeerSnapshotsSurviveOpen: the peer holds a read snapshot
// across another process's open. Its reads are served as before, and a write
// transaction begun from that snapshot is not refused as stale: the header
// it compares with is the one it read (ErrBusySnapshot otherwise).
func TestOpenAdopt_PeerSnapshotsSurviveOpen(t *testing.T) {
	for _, mode := range []CheckpointMode{CheckpointPassive, CheckpointTruncate} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db, path := openAdoptPeer(t, 20)
			require.NoError(t, db.Checkpoint(mode))

			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { _ = rtx.Rollback() }()
			ns, err := rtx.GetNamespace(openAdoptNS)
			require.NoError(t, err)

			w := db.pager.wal
			snap, _, _, slot, err := w.beginReadHdr()
			require.NoError(t, err)

			rows, _, openErr := openAdoptRun(t, path)
			require.Empty(t, openErr)
			require.Equal(t, 20, rows)

			require.Equal(t, 20, countKeysInReadTx(t, rtx, ns), "the peer's read snapshot")
			_, err = w.beginWriteWithSnapshot(snap)
			require.NoError(t, err, "a write from the snapshot taken before the open")
			w.endWrite()
			w.endRead(slot)
		})
	}
}

// TestOpenAdopt_KeepsPeerRestart: a writer restarted the log (the header says
// no frames, with the next log's salts) and its transaction ended before it
// wrote the WAL header, so the WAL file still holds the previous log. An
// open keeps the restart; rebuilding from the file would bring the previous
// log's frames back into the index.
func TestOpenAdopt_KeepsPeerRestart(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	w := db.pager.wal
	old, valid := w.index.readHeader()
	require.True(t, valid)
	require.NotZero(t, old.mxFrame)

	_, err := w.beginWrite()
	require.NoError(t, err)
	w.mu.Lock()
	err = w.restartLogLocked()
	w.mu.Unlock()
	w.endWrite()
	require.NoError(t, err)
	restarted, valid := w.index.readHeader()
	require.True(t, valid)
	require.Zero(t, restarted.mxFrame, "setup: the log is restarted")
	require.NotEqual(t, old.aSalt, restarted.aSalt)
	before := openAdoptSnapshot(t, db)

	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 20, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db), "the open replaced the peer's restart")

	dmsPutRange(t, db, openAdoptNS, 20, 30)
	rows, _, openErr = openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 30, rows)
}

// TestOpenAdopt_TornHeaderIsRecovered: the header copies disagree and no
// writer is publishing (a writer died between its two copies). An open must
// not adopt it: it rebuilds the index from the WAL file under the write
// lock, and the attached peer reads the repaired header.
func TestOpenAdopt_TornHeaderIsRecovered(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	idx := db.pager.wal.index
	good, valid := idx.readHeader()
	require.True(t, valid)
	region, err := idx.shm.region(0, true)
	require.NoError(t, err)
	region[16] ^= 0x01
	_, valid = idx.readHeader()
	require.False(t, valid, "setup: the header is torn")

	rows, _, openErr := openAdoptRun(t, path)
	require.Empty(t, openErr)
	require.Equal(t, 20, rows)

	repaired, valid := idx.readHeader()
	require.True(t, valid, "the open left the header torn")
	require.Equal(t, good.mxFrame, repaired.mxFrame)
	require.Equal(t, good.nPage, repaired.nPage)
	require.Equal(t, good.aSalt, repaired.aSalt)
	require.Equal(t, 20, countKeys(t, db, openAdoptNS))
}

// TestOpenAdopt_TornHeaderWaitsForWriter: the header is torn and a peer
// holds the write lock, which is what a writer between its two copies looks
// like. The open neither adopts nor rebuilds: it retries (the write lock is
// busy and nobody is in recovery: WAL_RETRY, wal.c:3103-3105) until the
// header reads valid, and leaves the writer's header as it is.
func TestOpenAdopt_TornHeaderWaitsForWriter(t *testing.T) {
	db, path := openAdoptPeer(t, 20)
	idx := db.pager.wal.index
	region, err := idx.shm.region(0, true)
	require.NoError(t, err)
	before := openAdoptSnapshot(t, db)
	require.NoError(t, idx.lock(lockWrite, lockExclusive))
	region[16] ^= 0x01

	// The opener runs beside this goroutine, which is the writer: it
	// finishes once the opener is in its retry loop, where the opener waits
	// for the go-ahead. Nothing but this goroutine touches the header.
	retried := filepath.Join(t.TempDir(), "retried")
	cmd := exec.Command(os.Args[0], "-test.run=^TestOpenAdoptChild$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), openAdoptEnvPath+"="+path, openAdoptEnvRetried+"="+retried)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	// The go-ahead is given on every way out of the test, so the opener
	// never waits for a parent that has given up.
	goAhead := sync.OnceFunc(func() { _ = os.WriteFile(retried+".go", nil, 0o644) })
	defer goAhead()

	inLoop := false
	var waitErr error
	done := false
	for i := 0; i < 30000 && !inLoop && !done; i++ {
		if _, err := os.Stat(retried); err == nil {
			inLoop = true
			break
		}
		select {
		case waitErr = <-exited:
			done = true
		case <-time.After(time.Millisecond):
		}
	}
	region[16] ^= 0x01
	require.NoError(t, idx.unlock(lockWrite, lockExclusive))
	goAhead()
	if !done {
		waitErr = <-exited
	}
	require.True(t, inLoop, "the open never retried:\n%s", out.String())

	rows, _, openErr := openAdoptReport(t, out.Bytes(), waitErr)
	require.Empty(t, openErr)
	require.Equal(t, 20, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db), "the open rebuilt the header a writer was publishing")
}

// TestOpenAdopt_FirstAttacherRecoversFromStub: with no process attached the
// election leaves a 3-byte wal-index, whatever it held, so the first open
// after a crash cannot adopt anything: it rebuilds from the WAL file and
// publishes a header a second process then adopts.
func TestOpenAdopt_FirstAttacherRecoversFromStub(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	db, err := testOpen(t, path, openAdoptOpts)
	require.NoError(t, err)
	dmsPutRange(t, db, openAdoptNS, 0, 20)
	// Copied by another process: an open and close of the wal-index file
	// here would drop this process's locks on it (cpViaChild).
	crash := filepath.Join(dir, "crash.db")
	cpViaChild(t, path+"-wal-shm", crash+"-wal-shm")
	dmsPutRange(t, db, openAdoptNS, 20, 40)

	// The crash image: the database and the whole log, beside a wal-index
	// whose valid header predates the last commit.
	cpViaChild(t, path, crash)
	cpViaChild(t, path+"-wal", crash+"-wal")
	require.NoError(t, db.Close())

	db2, err := testOpen(t, crash, openAdoptOpts)
	require.NoError(t, err)
	defer func() { _ = db2.Close() }()
	require.Equal(t, 40, countKeys(t, db2, openAdoptNS), "the first attacher adopted a stale wal-index")
	before := openAdoptSnapshot(t, db2)

	rows, _, openErr := openAdoptRun(t, crash)
	require.Empty(t, openErr)
	require.Equal(t, 40, rows)
	require.Equal(t, before, openAdoptSnapshot(t, db2))
}

// TestOpenAdopt_OtherPageSizeRefused: the database file's header is damaged
// and names another valid page size, which the opener is configured with. The
// log beside it was written with the real page size, which the live
// wal-index header records (szPage): the open is refused, as the base's
// recovery refused a WAL header of another page size, and before a
// checkpoint could copy frames at the wrong offsets (wal.c:4383-4385).
func TestOpenAdopt_OtherPageSizeRefused(t *testing.T) {
	// A format that writes page 1 in every commit has a page-1 frame in the
	// log, whose header refuses the open by itself (page1HeaderAtOpen): the
	// case here is a log without one.
	useCurrentFormat(t)
	path := filepath.Join(t.TempDir(), "test.db")
	opts := openAdoptOpts
	opts.PageSize = 8192
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	dmsPutRange(t, db, openAdoptNS, 0, 20)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	// A commit that leaves page 1 alone: the rows are rewritten in place.
	dmsPutRange(t, db, openAdoptNS, 0, 20)
	frame, err := db.pager.wal.index.getLatest(1)
	require.NoError(t, err)
	require.Zero(t, frame, "setup: page 1 is not in the log's unbackfilled part")
	before := openAdoptSnapshot(t, db)

	// Bytes 16-17 of the header: 8192 becomes 4096. Written by another
	// process, as cpViaChild copies.
	out, err := exec.Command("sh", "-c", `printf '\020\000' | dd of="$1" bs=1 seek=16 conv=notrunc`, "sh", path).CombinedOutput()
	require.NoError(t, err, "dd: %s", out)

	_, _, openErr := openAdoptRun(t, path, openAdoptEnvPageSize+"=4096")
	require.Contains(t, openErr, ErrCorrupt.Error(), "an open with another page size than the log's")
	require.Equal(t, before, openAdoptSnapshot(t, db))
}
