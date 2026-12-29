package btree

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// tempFilePrefix begins the name of a temporary file,
// SQLITE_TEMP_FILE_PREFIX (os.h:77-79).
const tempFilePrefix = "anystore_"

// tempFileTries is the number of names tried in a directory
// (os_unix.c:6327-6338).
const tempFileTries = 11

// tempStore is the file of a temporary database (openTemp): the pager of one
// writes the pages its cache has no room for here instead of to a WAL, and
// reads them back from here. Page n is at (n-1)*pageSize, sealed by the
// database's codec if it has one. The cache never gives up page 1 (pagerStress).
// The file is created when the first page is written.
// ~ a Pager with tempFile set (pager.c:4994-5011)
// Or it is the output of a VACUUM INTO, which is there already and stays.
// It is the writer's, as the pager's codec scratch it seals pages in is.
type tempStore struct {
	p        *pager     // the temporary database's
	dbPath   string     // the database the temporary one is for, see openTempFile
	file     fileHandle // nil until a page is written
	leftover string     // the file's name, while it has one
	out      bool       // the file is an output: whoever opened it closes it
}

// name is what errors call the file.
func (s *tempStore) name() string {
	if s.out {
		return "copy"
	}
	return "temporary file"
}

// writePage writes a page the cache gives up.
// ~ pager_write_pagelist, which opens the file first (pager.c:4442-4445)
func (s *tempStore) writePage(pgno uint32, data []byte) error {
	if s.file == nil {
		f, leftover, err := openTempFile(s.dbPath)
		if err != nil {
			return fmt.Errorf("btree: create a temporary file: %w", err)
		}
		s.file, s.leftover = f, leftover
	}
	sealed, err := s.p.encryptPage(s.p.codecScratch, data, pgno)
	if err != nil {
		return err
	}
	if _, err = s.file.WriteAt(sealed, s.offset(pgno)); err != nil {
		return fmt.Errorf("btree: write page %d of the %s: %w", pgno, s.name(), err)
	}
	return nil
}

// readPage reads a page writePage has written into buf. A page that is not
// there in full is an error: every page of a temporary database is written
// before the cache lets it go. So is any error but io.EOF beside a whole page, as in
// dbFileReadErr.
// DRIFT: readDbPage fills what the file does not hold with zeros. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
func (s *tempStore) readPage(pgno uint32, buf []byte) error {
	if s.file == nil {
		return fmt.Errorf("btree: page %d is not in the temporary file", pgno)
	}
	if n, err := s.file.ReadAt(buf, s.offset(pgno)); n < len(buf) || err != nil && !errors.Is(err, io.EOF) {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("btree: read page %d of the %s: %w", pgno, s.name(), err)
	}
	plain, err := s.p.decryptPage(s.p.codecScratch, buf, pgno)
	if err != nil {
		return fmt.Errorf("btree: page %d of the %s: %w", pgno, s.name(), err)
	}
	copy(buf, plain)
	return nil
}

func (s *tempStore) offset(pgno uint32) int64 {
	return int64(pgno-1) * int64(s.p.pageSize)
}

// close closes the file, which removes it, and removes the name if it still
// has one. An output is left as it is.
func (s *tempStore) close() error {
	if s.file == nil || s.out {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	if s.leftover != "" {
		// On Windows the close has removed it.
		if rerr := osRemove(s.leftover); err == nil && !errors.Is(rerr, os.ErrNotExist) {
			err = rerr
		}
		s.leftover = ""
	}
	return err
}

// openTemp opens an empty temporary database with the format, the page size,
// the page cache size and the codec of db, for a vacuum of db to build its
// copy in. It is used by one write transaction, which is never committed: a
// page goes from the cache to the file and back, and Close removes the file.
// There is no file, and the cache keeps every page, when db is in memory.
//
// With out, the pager of a VACUUM INTO's output that has its file open, the pages
// go into that file instead, sealed with its codec and salt, and stay there: they
// are the output once those the cache still has are written too (image.writeOut).
// ~ the ATTACH of a database without a name, or with the output's (vacuum.c:223-287)
// DRIFT: the temporary database of an in-memory one has no file; SQLite's has. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
func (db *DB) openTemp(out *pager) (*DB, error) {
	main, codec := db.pager, db.pager.codec
	if out != nil {
		codec = out.codec
	}
	opts := Options{
		InMemory:              true,
		DisableAutoCheckpoint: true,
		MaxReaders:            1,
		PageSize:              main.pageSize,
		CacheSize:             db.opts.CacheSize,
		SchemaFormat:          max(db.SchemaFormat(), minSchemaFormat), // 0: never recorded
		UsePageSlab:           main.useSlab,
	}
	// An encrypted database shares its codec, so that no page leaves the
	// process in the clear and no key is derived again (SQLCipher's ATTACH
	// takes main's key, attach.c:250-260). The checksum codec holds its
	// database's verify flag and is not shared: the temporary database
	// verifies its pages whatever db does.
	if opts.Checksum = db.codecKind() == IntegrityChecksum; !opts.Checksum {
		opts.Codec = codec
	}
	tmp, err := Open("", opts)
	if err != nil {
		return nil, err
	}
	if got, want := tmp.pager.usableSize(), main.usableSize(); got != want {
		_ = tmp.Close()
		return nil, fmt.Errorf("btree: a temporary database would have %d usable bytes per page, the database has %d", got, want)
	}
	store := &tempStore{p: tmp.pager, dbPath: main.path}
	if out != nil {
		store.file, store.out = out.file, true
		tmp.pager.keySalt = out.keySalt // page 1 is written with it
	} else if main.inMemory || tempInMemory {
		return tmp, nil
	}
	// Nothing is cached yet, so no page is off the LRU for having been released by
	// a cache that was not purgeable.
	tmp.pager.writerCache.purgeable = true
	tmp.pager.temp = store
	return tmp, nil
}

// openTempFile creates a temporary file for the database at dbPath and
// removes its name, so that it goes with its descriptor however the process
// ends. leftover is the name if it could not be removed yet, on Windows
// always: who closes the file removes it then. A directory the file cannot be
// created in is passed over; with none left the last one's error is returned.
// ~ unixGetTempname (os_unix.c:6310-6342) and unixOpen for a file to be
// deleted on close (os_unix.c:6501-6502, 6749)
// DRIFT: the last directory is the database's, on Unix in place of the working one and on Windows after SQLite's only one, and a directory is tried by creating the file. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
func openTempFile(dbPath string) (f fileHandle, leftover string, err error) {
	for _, dir := range append(systemTempDirs(), filepath.Dir(dbPath)) {
		if f, leftover, err = createTempFile(dir); err == nil {
			return f, leftover, nil
		}
	}
	return nil, "", err
}

// createTempFile is openTempFile for one directory.
func createTempFile(dir string) (f fileHandle, leftover string, err error) {
	for range tempFileTries {
		var id [8]byte
		if _, err = rand.Read(id[:]); err != nil {
			return nil, "", err
		}
		name := filepath.Join(dir, tempFilePrefix+hex.EncodeToString(id[:]))
		f, err = osOpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL|tempFileFlags, 0o600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if osRemove(name) != nil {
			leftover = name
		}
		return f, leftover, nil
	}
	return nil, "", err
}
