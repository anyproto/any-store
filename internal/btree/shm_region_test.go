//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// attachAsPeer makes the following attaches to wal-index files behave as
// another process's: the probe of the DMS byte reports a shared holder, so
// the file is joined as it is. In one process the election would truncate
// it (newPlatformShm). writeBusy also refuses the write lock, as a peer
// inside a write transaction does.
func attachAsPeer(t *testing.T, writeBusy bool) {
	t.Helper()
	prev := sysFcntl
	real := prev
	if real == nil {
		real = sysFcntlFlock
	}
	sysFcntl = func(fd uintptr, cmd int, flock *syscall.Flock_t) syscall.Errno {
		switch {
		case flock.Start == shmDMSOffset && cmd == syscall.F_GETLK:
			flock.Type = syscall.F_RDLCK
			return 0
		case writeBusy && flock.Start == shmLockOffset(lockWrite) && cmd == syscall.F_SETLK && flock.Type == syscall.F_WRLCK:
			return syscall.EAGAIN
		}
		return real(fd, cmd, flock)
	}
	t.Cleanup(func() { sysFcntl = prev })
}

// TestShmRegion_FailedExtensionIsNotMappable: the disk fills while the
// wal-index file grows by a segment. The file must not reach the segment's
// length: a segment whose length is there is mapped by every process that
// asks without create (a rollback's cleanup, a peer's lookup), and its pages
// without storage fault. unixShmMap grows the file by its page-end writes
// alone and stops at the first that fails (os_unix.c:5178-5186).
func TestShmRegion_FailedExtensionIsNotMappable(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func() (int, error)
		want error
	}{
		{"the write fails", func() (int, error) { return 0, syscall.ENOSPC }, syscall.ENOSPC},
		// A write that reports no error and wrote nothing left the file as
		// it was: `seekAndWriteFd(...)!=1` (os_unix.c:5182).
		{"the write is short", func() (int, error) { return 0, nil }, io.ErrShortWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.idx")
			wi, err := newWalIndex(path, false)
			require.NoError(t, err)
			defer func() { _ = wi.close(false) }()
			_, err = wi.shm.region(0, true)
			require.NoError(t, err)

			// One mapping covers a group of segments (several where the OS
			// page is larger than a segment): the segment to add is the
			// first of the next group.
			perMap := shmRegionsPerMap()
			group := int64(perMap) * shmRegionSize
			seg := perMap
			partial := group + 2*shmPageSize

			writes := 0
			prev := shmExtendWrite
			shmExtendWrite = func(f fileHandle, b []byte, off int64) (int, error) {
				if writes++; writes == 3 {
					return tc.fail()
				}
				return prev(f, b, off)
			}
			defer func() { shmExtendWrite = prev }()

			_, err = wi.shm.region(seg, true)
			require.ErrorIs(t, err, tc.want)
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, partial, info.Size(), "the file ends at the last page that was written")
			_, err = wi.shm.region(seg, false)
			require.ErrorIs(t, err, errShmSegmentMissing, "a segment the file holds only in part was mapped")

			// A rollback over the segment that could not be had leaves it
			// alone.
			_, _, zero := htSegmentInfo(seg)
			wi.shmCleanupFromFrame(zero, zero+10)
			info, err = os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, partial, info.Size())

			// With room again the extension goes on from where it stopped.
			shmExtendWrite = prev
			region, err := wi.shm.region(seg, true)
			require.NoError(t, err)
			require.Len(t, region, shmRegionSize)
			info, err = os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, 2*group, info.Size())
		})
	}
}

// TestWalOpen_MappingErrorIsReturned: the opener cannot map the wal-index
// (ENOMEM) while a peer holds the write lock over a valid header. The open
// returns the mapping's error at once, as walIndexReadHdr returns
// walIndexPage's (`return rc; /* Any other non-OK return is just an error
// */`, wal.c:2680); it is not a torn header to retry until ErrProtocol.
func TestWalOpen_MappingErrorIsReturned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")
	first := newWal(path, 4096)
	require.NoError(t, first.open())
	defer func() { _ = first.close(false) }()
	_, valid := first.index.readHeader()
	require.True(t, valid)

	attachAsPeer(t, true)
	prevMmap := sysMmap
	sysMmap = func(int, int64, int, int, int) ([]byte, error) { return nil, syscall.ENOMEM }
	defer func() { sysMmap = prevMmap }()
	prevSleep := walRetrySleep
	walRetrySleep = func(time.Duration) {}
	defer func() { walRetrySleep = prevSleep }()

	second := newWal(path, 4096)
	err := second.open()
	if err == nil {
		_ = second.close(false)
	}
	require.ErrorIs(t, err, syscall.ENOMEM)
	require.False(t, errors.Is(err, ErrProtocol))
}

// TestWalRetry_EveryPauseIsFollowedByAnAttempt: a writer is between its two
// header copies for as long as the retry loop lasts, and finishes during the
// loop's last pause. The begin made after that pause reads the header: the
// loop pauses and then tries (wal.c:3043-3076), it does not give up after a
// pause without looking again.
func TestWalRetry_EveryPauseIsFollowedByAnAttempt(t *testing.T) {
	prevSleep := walRetrySleep
	walRetrySleep = func(time.Duration) {}
	defer func() { walRetrySleep = prevSleep }()
	defer func() { testWalRetryHook = nil }()

	path := filepath.Join(t.TempDir(), "test.db")
	db, err := testOpen(t, path, openAdoptOpts)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	dmsPutRange(t, db, openAdoptNS, 0, 20)
	w := db.pager.wal
	region, err := w.index.shm.region(0, true)
	require.NoError(t, err)
	var good [2 * walIndexHdrSize]byte
	copy(good[:], region)

	// The writer never finishes: the loop gives up, and its last pause is
	// noted.
	require.NoError(t, w.index.lock(lockWrite, lockExclusive))
	region[16] ^= 0x01
	last, pauses := -1, 0
	testWalRetryHook = func(cnt int) { last, pauses = cnt, pauses+1 }
	_, _, _, _, err = w.beginReadHdr()
	require.ErrorIs(t, err, ErrProtocol)
	require.Equal(t, walRetryProtocolLimit-1, pauses, "100 attempts have 99 pauses between them")

	// The writer finishes during that last pause.
	testWalRetryHook = func(cnt int) {
		if cnt == last {
			region[16] ^= 0x01
			_ = w.index.unlock(lockWrite, lockExclusive)
		}
	}
	_, _, _, slot, err := w.beginReadHdr()
	require.NoError(t, err, "the header became valid during the last pause")
	w.endRead(slot)
	require.True(t, bytes.Equal(good[:], region[:2*walIndexHdrSize]))
}

// TestWalReset_TouchesNoHashSegment: a process attached to a wal-index that
// another process grew to several segments resets the log. It maps the
// header's segment and no other, and the hash tables keep their bytes:
// walRestartHdr leaves them to the next log (wal.c:2146-2160, 1315-1319).
func TestWalReset_TouchesNoHashSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.idx")
	writer, err := newWalIndex(path, false)
	require.NoError(t, err)
	defer func() { _ = writer.close(false) }()
	const nFrames = 2*htNPage + 10 // three segments
	for f := uint32(1); f <= nFrames; f++ {
		require.NoError(t, writer.set(f+1, f))
	}
	var before [3][]byte
	for seg := range before {
		region, err := writer.shm.region(seg, false)
		require.NoError(t, err)
		before[seg] = bytes.Clone(region[htHdrSize:])
	}

	attachAsPeer(t, false)
	peer, err := newWalIndex(path, false)
	require.NoError(t, err)
	defer func() { _ = peer.close(false) }()
	peer.reset(true)

	// Mappings, not segments: one mapping covers several segments where
	// the OS page is larger than a segment.
	mapped := 0
	for _, m := range peer.shm.(*mmapShm).baseMaps {
		if m != nil {
			mapped++
		}
	}
	require.LessOrEqual(t, mapped, 1, "the reset mapped hash segments it had no use for")
	for seg := range before {
		region, err := writer.shm.region(seg, false)
		require.NoError(t, err)
		require.True(t, bytes.Equal(before[seg], region[htHdrSize:]), "segment %d was rewritten by the reset", seg)
	}
}
