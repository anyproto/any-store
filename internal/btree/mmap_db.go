//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
)

// errMmapNotRealFile signals that the active fileHandle is not the real OS
// file (e.g. a custom VFS File injected for fault injection), so there is no
// raw fd whose bytes are guaranteed to equal its ReadAt. Mmap is disabled and
// reads fall back to File.ReadAt — the analogue of SQLite leaving bUseFetch=0
// when the VFS lacks xFetch (pager.c:3536-3539 pagerFixMaplimit).
var errMmapNotRealFile = errors.New("btree: mmap unavailable: file is not a real OS file")

// dbMmap holds the optional mmap region for the database file. When
// enabled, reads of any offset within [0, curSize) memcpy from the
// mapping instead of calling pread. Writes go through WriteAt and are
// coherent via the OS unified page cache (linux/darwin).
//
// Modeled on SQLite's unixFile mmap fields (os_unix.c:271-275):
//   - maxSize   ~ mmapSizeMax   (configured cap; 0 disables, for good)
//   - mapped    ~ pMapRegion    (the base pointer of the mapping)
//   - len(mapped) ~ mmapSizeActual (bytes the mapping has)
//   - len(region) ~ mmapSize    (bytes of it that reads may use)
//
// Unlike SQLite, we do NOT expose a zero-copy fetch — callers copy bytes
// out. That skips SQLite's nFetchOut reference counting
// (os_unix.c:5750-5776 unixUnfetch) at the cost of not saving the memcpy.
// Measurement shows pread-syscall overhead dominates on large-blob reads,
// so the memcpy cost is secondary.
// DRIFT: the mapping is kept when a reader begins on a changed snapshot; SQLite unmaps it (pager.c:3261-3264). See docs/btree/NOTES.md#drift-2026-12-25-6-the-mapping-outlives-a-changed-snapshot
type dbMmap struct {
	mu     sync.RWMutex
	file   fileHandle
	region []byte // the start of mapped that reads may use; len() == curSize
	mapped []byte // the slice sysMmap returned, which sysMunmap needs whole
	// maxSize is the configured cap (Config.MmapSize). remap sets it to 0 with
	// mu held; mayHold reads it without.
	maxSize atomic.Int64
}

// newDBMmap returns a disabled dbMmap when maxSize <= 0 (SQLite
// PRAGMA mmap_size = 0 equivalent), whose readAt always returns false.
func newDBMmap(file fileHandle, maxSize int64) *dbMmap {
	m := &dbMmap{file: file}
	m.maxSize.Store(maxSize)
	return m
}

// readAt copies [off, off+len(dst)) from the mapping into dst, returning
// ok=true on success. The copy happens WHILE the read lock is held, so
// a concurrent remap()/unmap() cannot munmap the backing memory out from
// under us. Returns ok=false on: disabled, mapping not yet created, or
// a range not within the current window — caller falls back to ReadAt.
//
// Mirrors SQLite's unixFetch (os_unix.c:5714-5738) but eliminates the
// nFetchOut reference counting (which SQLite needs for its zero-copy
// contract — pointer into the mapping returned to the caller): we
// memcpy inside the critical section so there is never an outstanding
// pointer into the mapping past the lock release.
func (m *dbMmap) readAt(dst []byte, off int64) (ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	end := off + int64(len(dst))
	if off < 0 || end > int64(len(m.region)) {
		return false
	}
	copy(dst, m.region[off:end])
	return true
}

// remap maps the database file as long as it is now, at most maxSize bytes of it,
// for a read that ends at need, which mayHold let through and the window does not
// hold. When there is nothing larger to map, the mapping stays as it is.
//
// So the mapping ends where the file ended when it was asked for its size: past the
// end of its file a mapping shows zeros, up to the end of the system's page, and
// behind that a read of it is a SIGBUS. When another process cuts the file after
// that, even before the mmap, the page count of a reader's snapshot keeps its reads
// out of what is gone.
//
// The size is asked for with mu held. truncated, which runs after the file was
// cut, then comes after a mapping made with the size from before the cut, and
// lowers it.
//
// ~ unixMapfile(pFd, -1) (os_unix.c:5677-5699) and unixRemapfile
// (os_unix.c:5585-5659): a size that cannot be read is the error of the read
// (SQLITE_IOERR_FSTAT); a mapping that cannot be made is no error, and none is
// tried after it.
// DRIFT: a mapping that has become too small is unmapped and made anew; SQLite extends it in place where it can (os_unix.c:5607-5640). See docs/btree/NOTES.md#drift-2026-06-25-15-remap-grows-mapping-to-a-single-page-end-and-always-full-unmaps-re-mma
func (m *dbMmap) remap(need int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if need <= int64(len(m.region)) {
		return nil // mapped by another reader since
	}
	fd, err := fdFromFile(m.file)
	if errors.Is(err, errMmapNotRealFile) {
		// The active file is a custom VFS File (no real raw fd whose
		// bytes equal its ReadAt). Permanently disable mmap for this
		// dbMmap so every read falls through to File.ReadAt. This is
		// the exact analogue of SQLite leaving bUseFetch=0 when the VFS
		// lacks xFetch (pager.c:3536-3539): all reads then go through
		// the injected File.ReadAt, restoring interception/fault
		// injection.
		m.maxSize.Store(0)
		return nil
	}
	if err != nil {
		return err
	}
	info, err := m.file.Stat()
	if err != nil {
		return err
	}
	size := min(info.Size(), m.maxSize.Load()) // 0 when an mmap failed while this read waited
	if size <= int64(len(m.region)) {
		return nil
	}
	if m.mapped != nil {
		_ = sysMunmap(m.mapped)
		m.region, m.mapped = nil, nil
	}
	b, err := sysMmap(fd, 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		// The next one would probably fail too (os_unix.c:5652-5655).
		m.maxSize.Store(0)
		if debugTrace {
			trace("dbMmap: mmap of %d bytes failed, reading the file from now on: %v", size, err)
		}
		return nil
	}
	m.region, m.mapped = b, b
	return nil
}

// truncated lowers the size reads may use to size, that of the file, which
// the caller has just truncated: the mapping beyond the end of its file cannot
// be read (SIGBUS). A file that grows again is mapped anew by remap. ~ the end
// of unixTruncate, which lowers mmapSize and leaves mmapSizeActual
// (os_unix.c:3994-4001).
func (m *dbMmap) truncated(size int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if size < int64(len(m.region)) {
		m.region = m.region[:size]
	}
}

// unmap tears down the mapping. Matches SQLite's unixUnmapfile
// (os_unix.c:5560-5568).
func (m *dbMmap) unmap() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mapped == nil {
		return nil
	}
	err := sysMunmap(m.mapped)
	m.region, m.mapped = nil, nil
	return err
}

// mayHold reports whether the mapping has, or can come to have, what lies before
// end: not when it is disabled, and not past maxSize. It takes no lock.
func (m *dbMmap) mayHold(end int64) bool {
	return m != nil && end <= m.maxSize.Load()
}

// fdFromFile extracts the OS fd from a fileHandle, but ONLY when the handle
// is the real OS file (*os.File), whose raw-fd bytes are guaranteed to equal
// its ReadAt. On the default build (fileHandle = *os.File) the assert always
// holds. On the vfs build (fileHandle = File interface), the default
// os.OpenFile still returns an *os.File so the real-OS path keeps mmap; an
// injected custom File fails the assert and yields errMmapNotRealFile so the
// caller falls back to File.ReadAt. This mirrors SQLite gating mmap on the
// VFS providing its own xFetch (bUseFetch only set when iVersion>=3,
// pager.c:3536-3539); SQLite never reaches around an active VFS to mmap a raw
// fd (getPageMMap fetches via the SAME VFS, pager.c:5682).
func fdFromFile(f fileHandle) (int, error) {
	if f == nil {
		return -1, os.ErrClosed
	}
	if of, ok := any(f).(*os.File); ok {
		return int(of.Fd()), nil
	}
	return -1, errMmapNotRealFile // custom VFS file: no equivalent raw fd
}
