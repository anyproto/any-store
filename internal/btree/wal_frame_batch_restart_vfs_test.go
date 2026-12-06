//go:build vfs && (linux || darwin) && (amd64 || arm64)

package btree

// The chunked frame writes (wal_frame_batch_vfs_test.go) with the writer's log
// restart (wal_writer_restart_test.go) and the schema format 6 page-1 rule.
// writeFrames must keep walFrames' order (wal.c:4067-4115): the restart
// before any frame, a restarted log's header written and synced before its
// first frame, then the frames in chunks, then the sync, and only then the
// commit published. A chunk that fails leaves the last commit as it was, and
// after a restart the transaction unwinds to the start of the new log.

import (
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

var errInjectedChunk = errors.New("injected WAL chunk write failure")

// chunkRows rows of 300 bytes fill about 200 leaves of 4 KiB: three chunks of
// walFrameBatchMax or more.
const chunkRows = 2500

// chunkModes are restartModes with a cache that holds a whole chunkRows
// commit, so that the commit writes it rather than the cache spilling it page
// by page.
func chunkModes() []restartMode {
	out := make([]restartMode, len(restartModes))
	for i, m := range restartModes {
		m.opts.CacheSize = 4000
		out[i] = m
	}
	return out
}

// walEvent is a write or a sync of the WAL file, or a writer step (a
// testRestartLogHook step, "pre-publish" from testCommitPublishErrHook), with
// the writer's append position at that instant (nFrame and the running
// checksums), the committed position (frame and size) and, with shared
// memory, the live wal-index header's.
type walEvent struct {
	kind     string
	off      int64
	n        int
	nFrame   uint32
	ck1, ck2 uint32
	mx       uint32
	size     uint32
	shmMx    uint32
	shmSize  uint32
}

// chunkBase is where one commit's writeFrames call starts, after any restart:
// the frame it appends after and the checksum chain there, which must not
// move until every chunk is written, and the committed position (frame and
// size), which must stay published until the frames are written and synced.
type chunkBase struct {
	start          uint32
	cksum1, cksum2 uint32
	committed      uint32
	size           uint32
}

// restartBase is a chunkBase after a restart: frame 0 of the new log with its
// seed checksums, the restart's committed frame 0 and the kept size.
func restartBase(w *wal, size uint32) chunkBase {
	return chunkBase{cksum1: w.genSeed1.Load(), cksum2: w.genSeed2.Load(), size: size}
}

// appendBase is a chunkBase at w's position now, before a commit that does
// not start the log over.
func appendBase(w *wal) chunkBase {
	committed, size := w.index.mxCommitFrame.LoadPos()
	return chunkBase{start: w.nFrame.Load(), cksum1: w.cksum1, cksum2: w.cksum2, committed: committed, size: size}
}

// orderedWAL logs the WAL file's writes and syncs while armed, and can fail
// one chunk: a write of whole frames past the WAL header.
type orderedWAL struct {
	File
	w         *wal
	shm       bool
	frameSize int

	mu      sync.Mutex
	armed   bool
	fail    string // "", "second": the second chunk, "commit": the chunk carrying the commit mark
	failed  bool
	chunks  int
	events  []walEvent
	onChunk func(n int) // after the n-th chunk landed, outside mu
}

// syncThroughFile sends the data syncs (VFS.Fdatasync) to the file's own
// Sync, where a wrapper the test put under the WAL sees them: by default
// Linux syncs the descriptor and skips the wrapper.
func syncThroughFile(t *testing.T) {
	SetVFS(VFS{Fdatasync: func(f File) error { return f.Sync() }})
	t.Cleanup(ResetVFS)
}

// wrapWAL puts an orderedWAL under w and logs the writer steps in it.
func wrapWAL(t *testing.T, w *wal) *orderedWAL {
	t.Helper()
	ow := &orderedWAL{File: w.file, w: w, shm: !w.inProcess && !w.inMemory, frameSize: int(walFrameSize) + int(w.pageSize)}
	w.file = ow
	syncThroughFile(t)
	testRestartLogHook = func(step string) { ow.step(step) }
	testCommitPublishErrHook = func() error { ow.step("pre-publish"); return nil }
	t.Cleanup(func() {
		testRestartLogHook = nil
		testCommitPublishErrHook = nil
	})
	return ow
}

// event runs on the writer's goroutine, inside writeFrames: the running
// checksums are the writer's own fields.
func (f *orderedWAL) event(kind string, off int64, n int) walEvent {
	mx, size := f.w.index.mxCommitFrame.LoadPos()
	e := walEvent{kind: kind, off: off, n: n, nFrame: f.w.nFrame.Load(), ck1: f.w.cksum1, ck2: f.w.cksum2, mx: mx, size: size}
	if f.shm {
		if hdr, ok := f.w.index.readHeader(); ok {
			e.shmMx, e.shmSize = hdr.mxFrame, hdr.nPage
		}
	}
	return e
}

func (f *orderedWAL) step(kind string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.armed {
		f.events = append(f.events, f.event(kind, 0, 0))
	}
}

func (f *orderedWAL) WriteAt(b []byte, off int64) (int, error) {
	f.mu.Lock()
	chunk := 0
	if f.armed {
		f.events = append(f.events, f.event("write", off, len(b)))
		if off >= walHeaderSize && len(b) > 0 && len(b)%f.frameSize == 0 {
			f.chunks++
			chunk = f.chunks
			last := b[len(b)-f.frameSize:]
			commitChunk := binary.BigEndian.Uint32(last[4:8]) != 0
			if !f.failed && (f.fail == "second" && chunk == 2 || f.fail == "commit" && commitChunk) {
				f.failed = true
				f.events[len(f.events)-1].kind = "failed-write"
				f.mu.Unlock()
				return 0, errInjectedChunk
			}
		}
	}
	onChunk := f.onChunk
	f.mu.Unlock()
	n, err := f.File.WriteAt(b, off)
	if chunk > 0 && err == nil && onChunk != nil {
		onChunk(chunk)
	}
	return n, err
}

func (f *orderedWAL) Sync() error {
	f.step("sync")
	return f.File.Sync()
}

func (f *orderedWAL) arm(fail string) {
	f.mu.Lock()
	f.armed, f.fail, f.failed, f.chunks, f.events = true, fail, false, 0, nil
	f.mu.Unlock()
}

func (f *orderedWAL) disarm() ([]walEvent, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed = false
	return f.events, f.failed
}

// checkChunks checks the events of one commit's writeFrames call that
// appends after b.start (the events before a restart in it are skipped). The
// chunk writes are contiguous from b.start's end, whole frames, at most
// walFrameBatchMax each, and each is written while nFrame and the running
// checksums are still b's: they advance only once every chunk is written.
// Every event up to the publication ("pre-publish", after the sync) sees the
// committed position, frame and size, and the live wal-index header's, still
// at b's. It returns the chunks' frame count and their number.
func checkChunks(t *testing.T, ev []walEvent, b chunkBase, frameSize int, shm bool) (frames, chunks int) {
	t.Helper()
	for i := len(ev) - 1; i >= 0; i-- {
		if ev[i].kind == "restarted" {
			ev = ev[i+1:]
			break
		}
	}
	next := int64(walHeaderSize) + int64(b.start)*int64(frameSize)
	published := false
	for i, e := range ev {
		if !published {
			require.Equal(t, b.committed, e.mx, "event %d (%s): the committed frame moved before the publication", i, e.kind)
			require.Equal(t, b.size, e.size, "event %d (%s): the committed size moved before the publication", i, e.kind)
			if shm {
				require.Equal(t, b.committed, e.shmMx, "event %d (%s): the wal-index header named the commit before the publication", i, e.kind)
				require.Equal(t, b.size, e.shmSize, "event %d (%s): the wal-index header's size moved before the publication", i, e.kind)
			}
			published = e.kind == "pre-publish"
		}
		if (e.kind != "write" && e.kind != "failed-write") || e.off < walHeaderSize || e.n%frameSize != 0 {
			continue
		}
		require.Equal(t, next, e.off, "event %d: chunk %d not contiguous with the frames before it", i, chunks+1)
		require.LessOrEqual(t, e.n, walFrameBatchMax, "event %d", i)
		require.Equal(t, b.start, e.nFrame, "event %d: nFrame advanced before chunk %d was written", i, chunks+1)
		require.Equal(t, [2]uint32{b.cksum1, b.cksum2}, [2]uint32{e.ck1, e.ck2}, "event %d: the checksums advanced before chunk %d was written", i, chunks+1)
		next += int64(e.n)
		frames += e.n / frameSize
		chunks++
	}
	return frames, chunks
}

// checkRestartOrder checks one commit's writeFrames that started the log over:
// nothing is written before the restart, the new log's header is written and
// synced before the first chunk (wal.c:4074-4116), the chunks hold the
// commit's frames numbered from 1, and the sync after the last chunk comes
// before the commit is published.
func checkRestartOrder(t *testing.T, ev []walEvent, b chunkBase, frameSize int, shm bool, wantFrames uint32) {
	t.Helper()
	at := func(kind string) int {
		for i, e := range ev {
			if e.kind == kind {
				return i
			}
		}
		return -1
	}
	iRestarted := at("restarted")
	require.GreaterOrEqual(t, iRestarted, 0, "the commit started the log over: %v", ev)
	for i := 0; i < iRestarted; i++ {
		require.NotEqual(t, "write", ev[i].kind, "event %d: a write before the restart: %v", i, ev)
	}
	rest := ev[iRestarted+1:]
	require.GreaterOrEqual(t, len(rest), 3, "%v", ev)
	require.Equal(t, walEvent{kind: "write", off: 0, n: walHeaderSize}, walEvent{kind: rest[0].kind, off: rest[0].off, n: rest[0].n},
		"the first write after the restart is the new log's header: %v", ev)
	require.Equal(t, "sync", rest[1].kind, "the header is synced before any frame: %v", ev)
	require.Equal(t, "header-synced", rest[2].kind, "%v", ev)
	frames, chunks := checkChunks(t, rest[3:], b, frameSize, shm)
	require.Equal(t, int(wantFrames), frames, "the chunks hold the commit's frames, from frame 1")
	require.GreaterOrEqual(t, chunks, 3, "setup: the commit spans several chunks")

	tail := rest[3+chunks:]
	var kinds []string
	for _, e := range tail {
		kinds = append(kinds, e.kind)
	}
	want := []string{"sync", "pre-publish"}
	if shm {
		want = append(want, "publish")
	}
	require.Equal(t, want, kinds, "after the last chunk: the sync, then the publication")
	require.Zero(t, tail[1].mx, "the commit is not published before its sync")
}

func restartAbsent(t *testing.T, db *DB, from, to int) {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ns, err := rtx.GetNamespace("t1")
	require.NoError(t, err)
	for i := from; i < to; i++ {
		_, err := rtx.Get(ns, binary.BigEndian.AppendUint32(nil, uint32(i)))
		require.ErrorIs(t, err, ErrKeyNotFound, "row %d of the failed commit", i)
	}
}

func readerPageCount(t *testing.T, db *DB) uint32 {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	return db.pager.readerDbSizeBound(rtx.cache)
}

// A commit that starts the log over and spans several chunks, in the three
// modes: the restart comes first, the new header is written and synced before
// the first chunk, the chunks hold frames 1..n, and the commit is published
// after the sync. The files as a crash leaves them (database and WAL, no
// shm) recover to the last commit at every point: with the new header and no
// frame, with the first chunk only, and after the commit.
func TestWriteFrames_RestartThenChunkedCommit(t *testing.T) {
	for _, m := range chunkModes() {
		t.Run(m.name, func(t *testing.T) {
			db, path := openRestartDB(t, m)
			restartPut(t, db, 0, 200, 1)
			require.NoError(t, db.Checkpoint(CheckpointPassive))
			w := db.pager.wal
			old := w.index.mxCommitFrame.LoadLocal()
			require.Equal(t, old, w.index.liveNBackfill(), "setup: the whole log is backfilled")
			gen := w.logGen.Load()
			_, size := w.index.mxCommitFrame.LoadPos()

			var ow *orderedWAL
			var atHeader, atChunk1 string
			if !m.opts.InMemory {
				ow = wrapWAL(t, w)
				ow.onChunk = func(n int) {
					if n == 1 {
						atChunk1 = restartCopyFiles(t, path, "at-chunk-1")
					}
				}
				testRestartLogHook = func(step string) {
					ow.step(step)
					if step == "header-synced" {
						atHeader = restartCopyFiles(t, path, "at-header")
					}
				}
				ow.arm("")
			}
			restartPut(t, db, 0, chunkRows, 2)

			require.Equal(t, gen+1, w.logGen.Load(), "the commit started the log over")
			frames := w.index.mxCommitFrame.LoadLocal()
			require.Equal(t, frames, w.nFrame.Load())
			perChunk := walFrameBatchMax / (int(walFrameSize) + int(w.pageSize))
			require.Greater(t, int(frames), 2*perChunk, "setup: the commit spans three chunks or more")
			if m.opts.InMemory {
				require.Len(t, w.memFrames, int(frames), "the commit's frames start the in-memory log")
			} else {
				ev, _ := ow.disarm()
				checkRestartOrder(t, ev, restartBase(w, size), ow.frameSize, ow.shm, frames)
			}
			restartCheck(t, db, 0, chunkRows, 2)
			require.NoError(t, db.IntegrityCheck())

			restartRecoverCopy(t, path, "after-commit", m, func(cdb *DB) {
				require.Equal(t, frames, cdb.pager.wal.index.mxCommitFrame.LoadLocal(), "recovery found the commit's frames from frame 1")
				restartCheck(t, cdb, 0, chunkRows, 2)
			})
			if !m.opts.InMemory {
				for _, p := range []string{atHeader, atChunk1} {
					require.NotEmpty(t, p, "setup: a crash copy at each point")
					cdb, err := testOpen(t, p, m.opts)
					require.NoError(t, err, p)
					restartCheck(t, cdb, 0, 200, 1)
					restartAbsent(t, cdb, 200, chunkRows)
					require.NoError(t, cdb.IntegrityCheck(), p)
					require.NoError(t, cdb.Close())
				}
			}
			db = restartReopen(t, db, path, m)
			restartCheck(t, db, 0, chunkRows, 2)
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// A chunk that fails after the log was started over in the same transaction
// (by the commit itself, or by a spill before it): the transaction unwinds to
// walBase(), frame 0 of the new log with its seed checksums and the size the
// transaction began with, not to the frame number it began at. The last
// commit stays readable and recoverable, and the retry writes a log that a
// crash copy recovers.
func TestWriteFrames_ChunkFaultAfterRestart(t *testing.T) {
	cases := []struct {
		name  string
		spill bool
		fail  string
	}{
		{"restart-at-commit/second-chunk", false, "second"},
		{"restart-at-commit/commit-chunk", false, "commit"},
		{"restart-at-spill/second-chunk", true, "second"},
		{"restart-at-spill/commit-chunk", true, "commit"},
	}
	for _, m := range chunkModes()[:2] { // the modes with a WAL file
		for _, c := range cases {
			t.Run(m.name+"/"+c.name, func(t *testing.T) {
				db, path := openRestartDB(t, m)
				restartPut(t, db, 0, 200, 1)
				require.NoError(t, db.Checkpoint(CheckpointPassive))
				w := db.pager.wal
				old := w.index.mxCommitFrame.LoadLocal()
				require.Equal(t, old, w.index.liveNBackfill(), "setup: the whole log is backfilled")
				gen := w.logGen.Load()
				_, size := w.index.mxCommitFrame.LoadPos()
				ow := wrapWAL(t, w)

				wtx, err := db.BeginWrite()
				require.NoError(t, err)
				if c.spill {
					restartPutTx(t, wtx, 0, 50, 2)
					restartSpillAll(t, db)
					require.Equal(t, gen+1, w.logGen.Load(), "setup: the spill started the log over")
					require.NotZero(t, w.nFrame.Load(), "setup: spilled frames in the new log")
				}
				restartPutTx(t, wtx, 0, chunkRows, 2)
				var b chunkBase // after the spill, the commit appends to the spilled frames
				if c.spill {
					b = appendBase(w)
				}
				ow.arm(c.fail)
				require.ErrorIs(t, wtx.Commit(), errInjectedChunk)
				ev, failed := ow.disarm()
				require.True(t, failed, "setup: a chunk failed")
				require.Equal(t, gen+1, w.logGen.Load(), "setup: the log was started over")
				if !c.spill {
					b = restartBase(w, size)
				}
				_, chunks := checkChunks(t, ev, b, ow.frameSize, ow.shm)
				if c.fail == "commit" {
					require.GreaterOrEqual(t, chunks, 3, "setup: the commit chunk is not the first")
				}

				// walBase(): the start of the new log, its seed, and the size
				// the transaction began with.
				require.Zero(t, w.nFrame.Load(), "the unwind went to the start of the new log (old end %d)", old)
				require.Equal(t, w.genSeed1.Load(), w.cksum1)
				require.Equal(t, w.genSeed2.Load(), w.cksum2)
				f, n := w.index.mxCommitFrame.LoadPos()
				require.Zero(t, f)
				require.Equal(t, size, n)
				require.Zero(t, w.index.maxFrame.Load())
				if ow.shm {
					hdr, valid := w.index.readHeader()
					require.True(t, valid)
					require.Zero(t, hdr.mxFrame, "the failed commit was not published")
					require.Equal(t, size, hdr.nPage)
				}
				require.Equal(t, size, readerPageCount(t, db))
				restartCheck(t, db, 0, 200, 1)
				restartAbsent(t, db, 200, chunkRows)
				restartRecoverCopy(t, path, "after-fault", m, func(cdb *DB) {
					restartCheck(t, cdb, 0, 200, 1)
					restartAbsent(t, cdb, 200, chunkRows)
				})

				// The retry appends from frame 1 of the new log, in chunks.
				ow.arm("")
				restartPut(t, db, 0, chunkRows, 3)
				ev, _ = ow.disarm()
				frames, _ := checkChunks(t, ev, restartBase(w, size), ow.frameSize, ow.shm)
				require.Equal(t, int(w.nFrame.Load()), frames)
				require.Equal(t, w.nFrame.Load(), w.index.mxCommitFrame.LoadLocal())
				restartCheck(t, db, 0, chunkRows, 3)
				restartRecoverCopy(t, path, "after-retry", m, func(cdb *DB) {
					restartCheck(t, cdb, 0, chunkRows, 3)
				})
				db = restartReopen(t, db, path, m)
				restartCheck(t, db, 0, chunkRows, 3)
				require.NoError(t, db.IntegrityCheck())
			})
		}
	}
}

// A schema format 6 commit that changes no header field writes no page 1
// (commitNeedsPage1), so its frames are leaves only and its size is the
// commit mark on its last frame. Spanning several chunks, appended to the log
// or after a restart: a failed commit chunk leaves the last commit and its
// size, the retry is all leaves with the size on the commit frame alone, and
// a crash copy recovers it with that size.
func TestWriteFrames_Format6NoPage1Chunks(t *testing.T) {
	useCurrentFormat(t)
	for _, m := range chunkModes()[:2] { // the modes with a WAL file
		for _, restart := range []bool{false, true} {
			name := m.name + "/append"
			if restart {
				name = m.name + "/after-restart"
			}
			t.Run(name, func(t *testing.T) {
				db, path := openRestartDB(t, m)
				require.GreaterOrEqual(t, db.SchemaFormat(), uint32(schemaFormatTableLeaf), "setup: schema format 6")
				restartPut(t, db, 0, chunkRows, 1)
				w := db.pager.wal
				if restart {
					require.NoError(t, db.Checkpoint(CheckpointPassive))
					require.Equal(t, w.index.mxCommitFrame.LoadLocal(), w.index.liveNBackfill(), "setup: the whole log is backfilled")
				}
				gen := w.logGen.Load()
				base, size := w.index.mxCommitFrame.LoadPos()
				if restart {
					base = 0
				}
				ow := wrapWAL(t, w)

				// The same rows, the same sizes: every leaf, no header field.
				b := appendBase(w)
				ow.arm("commit")
				wtx, err := db.BeginWrite()
				require.NoError(t, err)
				restartPutTx(t, wtx, 0, chunkRows, 2)
				require.ErrorIs(t, wtx.Commit(), errInjectedChunk)
				ev, failed := ow.disarm()
				require.True(t, failed, "setup: the commit chunk failed")
				if restart {
					require.Equal(t, gen+1, w.logGen.Load(), "setup: the commit started the log over")
					iHdr := -1
					for i, e := range ev {
						if e.kind == "write" && e.off == 0 && e.n == walHeaderSize {
							iHdr = i
							break
						}
					}
					require.GreaterOrEqual(t, iHdr, 0, "the new log's header was written: %v", ev)
					require.Equal(t, "sync", ev[iHdr+1].kind, "and synced: %v", ev)
					for _, e := range ev[:iHdr] {
						require.NotEqual(t, "write", e.kind, "a frame before the new log's header: %v", ev)
					}
				}
				if restart {
					b = restartBase(w, size)
				}
				_, chunks := checkChunks(t, ev, b, ow.frameSize, ow.shm)
				require.GreaterOrEqual(t, chunks, 3, "setup: the commit spans several chunks")

				f, n := w.index.mxCommitFrame.LoadPos()
				require.Equal(t, base, f)
				require.Equal(t, size, n)
				require.Equal(t, base, w.nFrame.Load())
				if ow.shm {
					hdr, valid := w.index.readHeader()
					require.True(t, valid)
					require.Equal(t, base, hdr.mxFrame, "the failed commit was not published")
					require.Equal(t, size, hdr.nPage)
				}
				require.Equal(t, size, readerPageCount(t, db))
				restartCheck(t, db, 0, chunkRows, 1)
				restartRecoverCopy(t, path, "after-fault", m, func(cdb *DB) {
					restartCheck(t, cdb, 0, chunkRows, 1)
					require.Equal(t, size, readerPageCount(t, cdb))
				})

				b = appendBase(w)
				ow.arm("")
				restartPut(t, db, 0, chunkRows, 3)
				ev, _ = ow.disarm()
				frames, chunks := checkChunks(t, ev, b, ow.frameSize, ow.shm)
				require.GreaterOrEqual(t, chunks, 3, "setup: the retry spans several chunks")
				mx := w.index.mxCommitFrame.LoadLocal()
				require.Equal(t, base+uint32(frames), mx)
				got := p1Frames(t, path, int(w.pageSize), mx)[base:]
				for i, fr := range got {
					require.NotEqual(t, uint32(1), fr.pgno, "frame %d: a commit that changes no header field writes no page 1", base+uint32(i)+1)
					if i < len(got)-1 {
						require.Zero(t, fr.nTrunc, "frame %d", base+uint32(i)+1)
					}
				}
				require.Equal(t, size, got[len(got)-1].nTrunc, "the commit frame carries the size")
				_, n = w.index.mxCommitFrame.LoadPos()
				require.Equal(t, size, n)
				restartCheck(t, db, 0, chunkRows, 3)
				restartRecoverCopy(t, path, "after-retry", m, func(cdb *DB) {
					f, n := cdb.pager.wal.index.mxCommitFrame.LoadPos()
					require.Equal(t, mx, f)
					require.Equal(t, size, n)
					require.Equal(t, size, readerPageCount(t, cdb))
					restartCheck(t, cdb, 0, chunkRows, 3)
				})
				db = restartReopen(t, db, path, m)
				restartCheck(t, db, 0, chunkRows, 3)
				require.NoError(t, db.IntegrityCheck())
			})
		}
	}
}

// A transaction that spilled pages and then changed them again writes them
// over their spilled frames in place (wal.c:4138-4153), between the chunks of
// its appended frames, and its commit rewrites the checksum chain from the
// first frame written over before the sync (walRewriteChecksums,
// wal.c:4166-4169). Appended to the log, or after a restart by the spill: the
// commit succeeds and the database and WAL without the shm recover it, which
// they do only if the chain was rewritten.
func TestWriteFrames_ReusedFramesWithChunks(t *testing.T) {
	for _, m := range chunkModes()[:2] { // the modes with a WAL file
		for _, restart := range []bool{false, true} {
			name := m.name + "/append"
			if restart {
				name = m.name + "/after-restart"
			}
			t.Run(name, func(t *testing.T) {
				db, path := openRestartDB(t, m)
				restartPut(t, db, 0, 200, 1)
				w := db.pager.wal
				if restart {
					require.NoError(t, db.Checkpoint(CheckpointPassive))
					require.Equal(t, w.index.mxCommitFrame.LoadLocal(), w.index.liveNBackfill(), "setup: the whole log is backfilled")
				}
				gen := w.logGen.Load()
				committed, _ := w.index.mxCommitFrame.LoadPos()
				if restart {
					committed = 0
				}
				ow := wrapWAL(t, w)

				wtx, err := db.BeginWrite()
				require.NoError(t, err)
				restartPutTx(t, wtx, 0, 100, 2)
				restartSpillAll(t, db)
				if restart {
					require.Equal(t, gen+1, w.logGen.Load(), "setup: the spill started the log over")
				}
				spilled := w.nFrame.Load()
				require.Greater(t, spilled, committed, "setup: frames spilled")
				// The spilled rows again, new values of the same size: their
				// pages are dirty again and go over their spilled frames. The
				// new rows are appended, in chunks.
				restartPutTx(t, wtx, 0, 100, 3)
				restartPutTx(t, wtx, 200, chunkRows, 3)
				b := appendBase(w)
				reused := DiagReuseFrames.Load()
				ow.arm("")
				require.NoError(t, wtx.Commit())
				ev, _ := ow.disarm()

				require.Greater(t, DiagReuseFrames.Load(), reused, "the spilled pages were written over their frames")
				frames, chunks := checkChunks(t, ev, b, ow.frameSize, ow.shm)
				require.GreaterOrEqual(t, chunks, 3, "setup: the commit spans several chunks")
				mx := w.index.mxCommitFrame.LoadLocal()
				require.Equal(t, spilled+uint32(frames), mx)
				lo := int64(walHeaderSize) + int64(committed)*int64(ow.frameSize)
				hi := int64(walHeaderSize) + int64(spilled)*int64(ow.frameSize)
				// Indexes in ev: the writes over spilled frames, the frame
				// header rewrites, the last chunk, and the commit's sync.
				var inPlace, rewrites []int
				lastChunk, commitSync := -1, -1
				for i, e := range ev {
					switch {
					case e.kind == "pre-publish":
						if commitSync < 0 && i > 0 && ev[i-1].kind == "sync" {
							commitSync = i - 1
						}
					case e.kind != "write":
					case e.n == int(w.pageSize) && e.off >= lo && e.off < hi:
						inPlace = append(inPlace, i)
					case e.n == walFrameSize:
						rewrites = append(rewrites, i)
					case e.off >= walHeaderSize && e.n%ow.frameSize == 0:
						lastChunk = i
					}
				}
				require.NotEmpty(t, inPlace, "page writes into the spilled frames")
				require.GreaterOrEqual(t, commitSync, 0, "the commit's sync, then its publication: %v", ev)

				restartCheck(t, db, 0, 100, 3)
				restartCheck(t, db, 100, 200, 1)
				restartCheck(t, db, 200, chunkRows, 3)
				restartRecoverCopy(t, path, "after-commit", m, func(cdb *DB) {
					require.Equal(t, mx, cdb.pager.wal.index.mxCommitFrame.LoadLocal(), "recovery found the whole commit")
					restartCheck(t, cdb, 0, 100, 3)
					restartCheck(t, cdb, 100, 200, 1)
					restartCheck(t, cdb, 200, chunkRows, 3)
				})
				// SQLite's order: the chain is rewritten after the last frame is
				// written and before the commit's sync.
				require.NotEmpty(t, rewrites, "the frame headers from the first frame written over were rewritten")
				require.Greater(t, rewrites[0], lastChunk, "the rewrite follows the last chunk")
				require.Less(t, rewrites[len(rewrites)-1], commitSync, "the rewrite precedes the commit's sync")
				db = restartReopen(t, db, path, m)
				restartCheck(t, db, 0, 100, 3)
				restartCheck(t, db, 100, 200, 1)
				restartCheck(t, db, 200, chunkRows, 3)
				require.NoError(t, db.IntegrityCheck())
			})
		}
	}
}
