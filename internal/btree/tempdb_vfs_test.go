//go:build vfs && !(js && wasm)

package btree

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

var errInjectedTemp = errors.New("injected failure of the temporary file")

// tempFaultFile is a temporary file whose reads and writes fail once their
// count is used up, or return half of what was asked for, or all of it with an error.
type tempFaultFile struct {
	File
	reads, writes int // calls that still work, -1 for all
	short         bool
	full          error // of a read that returns all
	closed        *int
}

func (f *tempFaultFile) use(left *int) bool {
	if *left > 0 {
		*left--
	}
	return *left != 0
}

func (f *tempFaultFile) ReadAt(b []byte, off int64) (int, error) {
	if f.use(&f.reads) {
		return f.File.ReadAt(b, off)
	}
	if f.short {
		return f.File.ReadAt(b[:len(b)/2], off)
	}
	if f.full != nil {
		n, _ := f.File.ReadAt(b, off)
		return n, f.full
	}
	return 0, errInjectedTemp
}

func (f *tempFaultFile) WriteAt(b []byte, off int64) (int, error) {
	if f.use(&f.writes) {
		return f.File.WriteAt(b, off)
	}
	n, _ := f.File.WriteAt(b[:len(b)/2], off)
	return n, errInjectedTemp
}

func (f *tempFaultFile) Close() error {
	*f.closed++
	return f.File.Close()
}

// withTempFault makes the test's temporary files fault ones.
func withTempFault(t *testing.T, fault tempFaultFile) (closed *int) {
	t.Helper()
	closed = new(int)
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil || !strings.HasPrefix(filepath.Base(name), tempFilePrefix) {
			return f, err
		}
		ff := fault
		ff.File, ff.closed = f, closed
		return &ff, nil
	}})
	t.Cleanup(ResetVFS)
	return closed
}

// tempRound writes 2000 rows to a temporary database with a cache of 20
// pages and reads them, and returns the first error.
func tempRound(t *testing.T, tmp *DB) (*WriteTx, error) {
	t.Helper()
	tx, err := tmp.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	for i := range 2000 {
		key, value := tempRow(i, 1)
		if err := tx.Put(ns, key, value); err != nil {
			return tx, err
		}
	}
	for i := range 2000 {
		key, _ := tempRow(i, 1)
		if _, err := tx.Get(ns, key); err != nil {
			return tx, err
		}
	}
	return tx, nil
}

func requireTempIsGone(t *testing.T, dir string, tx *WriteTx, tmp *DB, closed *int) {
	t.Helper()
	requireCacheUnpinned(t, tmp.pager.writerCache, "after the error")
	require.NoError(t, tx.Rollback())
	require.NoError(t, tmp.Close())
	require.Equal(t, 1, *closed)
	require.Empty(t, fileNames(t, dir))
}

func TestTempDB_WriteError(t *testing.T) {
	for _, after := range []int{0, 1, 100} {
		dir := tempFilesIn(t)
		closed := withTempFault(t, tempFaultFile{writes: after, reads: -1})
		_, tmp := openTempOf(t, Options{CacheSize: 20})
		tx, err := tempRound(t, tmp)
		require.ErrorIs(t, err, errInjectedTemp)
		// the transaction is over: SQLite's pager_error
		_, err = tx.CreateNamespace("u")
		require.ErrorIs(t, err, errInjectedTemp)
		requireTempIsGone(t, dir, tx, tmp, closed)
	}
}

func TestTempDB_ReadError(t *testing.T) {
	for _, after := range []int{0, 1, 100} {
		dir := tempFilesIn(t)
		closed := withTempFault(t, tempFaultFile{writes: -1, reads: after})
		_, tmp := openTempOf(t, Options{CacheSize: 20})
		tx, err := tempRound(t, tmp)
		require.ErrorIs(t, err, errInjectedTemp)
		requireTempIsGone(t, dir, tx, tmp, closed)
	}
}

func TestTempDB_ShortRead(t *testing.T) {
	for _, opts := range []Options{{}, {Checksum: true}} {
		dir := tempFilesIn(t)
		closed := withTempFault(t, tempFaultFile{writes: -1, reads: 5, short: true})
		opts.CacheSize = 20
		_, tmp := openTempOf(t, opts)
		tx, err := tempRound(t, tmp)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NotErrorIs(t, err, ErrCorrupt)
		require.NotErrorIs(t, err, ErrPageIntegrity)
		requireTempIsGone(t, dir, tx, tmp, closed)
	}
}

// A read can return the whole page and an error, which is an error, but for the end of
// the file.
func TestTempDB_FullReadWithAnError(t *testing.T) {
	for _, full := range []error{errInjectedTemp, io.EOF} {
		dir := tempFilesIn(t)
		closed := withTempFault(t, tempFaultFile{writes: -1, reads: 5, full: full})
		_, tmp := openTempOf(t, Options{CacheSize: 20})
		tx, err := tempRound(t, tmp)
		if full == io.EOF {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, full)
		}
		requireTempIsGone(t, dir, tx, tmp, closed)
	}
}

// closingFile is a temporary file whose Close fails with err, or takes the name
// with it, as FILE_FLAG_DELETE_ON_CLOSE does on Windows.
type closingFile struct {
	File
	name      string
	takesName bool
	err       error
}

func (f *closingFile) Close() error {
	err := f.File.Close()
	if f.takesName {
		_ = os.Remove(f.name)
	}
	return errors.Join(err, f.err)
}

// A name that cannot be removed while the file is open is removed when it is
// closed, if the close has not removed it. An error of either is the close's.
func TestTempDB_NameRemovedAtClose(t *testing.T) {
	for _, tc := range []struct {
		name  string
		file  closingFile
		stays bool // the second removal fails too
		want  error
	}{
		{name: "by its name"},
		{name: "by the close", file: closingFile{takesName: true}},
		{name: "not at all", stays: true, want: errInjectedTemp},
		{name: "after a failed close", file: closingFile{err: errInjectedTemp}, want: errInjectedTemp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := tempFilesIn(t)
			removes := 0
			SetVFS(VFS{
				OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
					if !strings.HasPrefix(filepath.Base(name), tempFilePrefix) {
						return os.OpenFile(name, flag, perm)
					}
					require.Equal(t, os.O_RDWR|os.O_CREATE|os.O_EXCL|tempFileFlags, flag)
					// without the flags the close takes the name only where closingFile does
					f, err := os.OpenFile(name, flag&^tempFileFlags, perm)
					if err != nil {
						return nil, err
					}
					cf := tc.file
					cf.File, cf.name = f, name
					return &cf, nil
				},
				Remove: func(name string) error {
					if strings.HasPrefix(filepath.Base(name), tempFilePrefix) {
						if removes++; removes == 1 || tc.stays {
							return errInjectedTemp
						}
					}
					return os.Remove(name)
				},
			})
			defer ResetVFS()
			_, tmp := openTempOf(t, Options{CacheSize: 20})
			tx, err := tempRound(t, tmp)
			require.NoError(t, err)
			require.Len(t, fileNames(t, dir), 1)
			require.NoError(t, tx.Rollback())
			require.ErrorIs(t, tmp.Close(), tc.want)
			require.Equal(t, 2, removes)
			require.Equal(t, tc.stays, len(fileNames(t, dir)) == 1)
		})
	}
}

// A VFS that knows the application's directory only: the temporary file goes
// beside the database. With no directory to go to, the last one's error is
// returned.
func TestTempDB_VFSDirectory(t *testing.T) {
	tempFilesIn(t)
	base := t.TempDir()
	known := filepath.Join(base, "db")
	require.NoError(t, os.Mkdir(known, 0o755))
	var tried []string
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		tried = append(tried, filepath.Dir(name))
		if filepath.Dir(name) != known {
			return nil, &fs.PathError{Op: "open", Path: name, Err: errInjectedTemp}
		}
		return os.OpenFile(name, flag, perm)
	}})
	defer ResetVFS()
	f, _, err := openTempFile(filepath.Join(known, "test.db"))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Equal(t, append(systemTempDirs(), known), tried)

	f, leftover, err := openTempFile(filepath.Join(base, "test.db"))
	require.Nil(t, f)
	require.Empty(t, leftover)
	require.ErrorIs(t, err, errInjectedTemp)
	var perr *fs.PathError
	require.ErrorAs(t, err, &perr)
	require.Equal(t, base, filepath.Dir(perr.Path))
}

// A name another file has is tried again with another one, up to eleven names.
func TestTempDB_NameTaken(t *testing.T) {
	dir := tempFilesIn(t)
	for _, taken := range []int{1, 10, 11} {
		names := map[string]bool{}
		SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			if filepath.Dir(name) == dir && len(names) < taken {
				names[name] = true
				return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrExist}
			}
			if filepath.Dir(name) != dir {
				return nil, &fs.PathError{Op: "open", Path: name, Err: errInjectedTemp}
			}
			return os.OpenFile(name, flag, perm)
		}})
		f, _, err := openTempFile(filepath.Join(t.TempDir(), "test.db"))
		ResetVFS()
		require.Len(t, names, taken)
		if taken < 11 {
			require.NoError(t, err)
			require.NoError(t, f.Close())
		} else {
			require.ErrorIs(t, err, errInjectedTemp)
		}
	}
}
