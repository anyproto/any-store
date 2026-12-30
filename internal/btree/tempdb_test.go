//go:build !(js && wasm)

package btree

// The temporary database of a vacuum: it keeps its pages in a file once the
// cache is full, and leaves nothing of it behind.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// tempFilesIn makes the test's temporary files go to a new directory.
func tempFilesIn(t testing.TB) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "tmp")
	require.NoError(t, os.Mkdir(dir, 0o755))
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, dir)
	}
	return dir
}

func fileNames(t testing.TB, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "._") { // of macOS, on FAT and exFAT
			names = append(names, e.Name())
		}
	}
	return names
}

// openTempOf opens a database with opts and a temporary one for it.
func openTempOf(t testing.TB, opts Options) (main, tmp *DB) {
	t.Helper()
	main, err := testOpen(t, filepath.Join(t.TempDir(), "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = main.Close() })
	tmp, err = main.openTemp(nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tmp.Close() })
	return main, tmp
}

func tempRow(i, version int) (key, value []byte) {
	key = binary.BigEndian.AppendUint32(nil, uint32(i))
	return key, bytes.Repeat(fmt.Appendf(nil, "row %d of version %d, ", i, version), 40)
}

// fillTemp writes n rows to a new namespace of tmp in a transaction it leaves
// open.
func fillTemp(t testing.TB, tmp *DB, n int) (*WriteTx, *Namespace) {
	t.Helper()
	tx, err := tmp.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	for i := range n {
		key, value := tempRow(i, 1)
		require.NoError(t, tx.Put(ns, key, value))
	}
	return tx, ns
}

var tempCodecs = []struct {
	name string
	opts Options
}{
	{"plain", Options{}},
	{"checksum", Options{Checksum: true}},
	{"encrypted", Options{Key: bytes.Repeat([]byte{7}, KeyLen)}},
}

func TestTempDB_SpillsAndReadsBack(t *testing.T) {
	const cache, rows = 200, 20000
	for _, tc := range tempCodecs {
		t.Run(tc.name, func(t *testing.T) {
			tempFilesIn(t)
			opts := tc.opts
			opts.CacheSize = cache
			main, tmp := openTempOf(t, opts)
			require.Equal(t, main.pager.usableSize(), tmp.pager.usableSize())
			require.Equal(t, main.SchemaFormat(), tmp.SchemaFormat())
			tx, ns := fillTemp(t, tmp, rows)
			p := tmp.pager
			require.Greater(t, p.dbSize.Load(), uint32(5000))
			require.NotNil(t, p.temp.file, "no page was spilled")
			require.Zero(t, p.wal.nFrame.Load(), "a page went to the log")

			version := make([]int, rows)
			for i := range version {
				version[i] = 1
			}
			rnd := rand.New(rand.NewSource(1))
			for range rows {
				i := rnd.Intn(rows)
				if rnd.Intn(4) == 0 {
					version[i]++
					key, value := tempRow(i, version[i])
					require.NoError(t, tx.Put(ns, key, value))
				}
				i = rnd.Intn(rows)
				key, want := tempRow(i, version[i])
				got, err := tx.Get(ns, key)
				require.NoError(t, err)
				require.True(t, bytes.Equal(want, got), "row %d", i)
				require.LessOrEqual(t, p.writerCache.nPage, cache+20)
			}
			n := 0
			cur := tx.NewCursor(ns)
			require.NoError(t, cur.First())
			for ; cur.Valid(); n++ {
				got, err := cur.Value()
				require.NoError(t, err)
				_, want := tempRow(n, version[n])
				require.True(t, bytes.Equal(want, got), "row %d", n)
				require.NoError(t, cur.Next())
			}
			cur.Close()
			require.Equal(t, rows, n)
			requireCacheUnpinned(t, p.writerCache, "after the scan")
			require.NoError(t, tx.Rollback())
			require.NoError(t, tmp.Close())
		})
	}
}

// Page 1 stays in the cache, or in the page store until it is changed: its
// place in the file is a hole.
func TestTempDB_PageOneIsNotInTheFile(t *testing.T) {
	tempFilesIn(t)
	_, tmp := openTempOf(t, Options{CacheSize: 20})
	tx, _ := fillTemp(t, tmp, 2000)
	defer tx.Rollback()
	p := tmp.pager
	require.NotNil(t, p.temp.file)
	buf := make([]byte, p.pageSize)
	_, err := p.temp.file.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, make([]byte, p.pageSize), buf)
}

func TestTempDB_NoFileWithoutSpill(t *testing.T) {
	dir := tempFilesIn(t)
	_, tmp := openTempOf(t, Options{})
	tx, _ := fillTemp(t, tmp, 1000)
	require.Nil(t, tmp.pager.temp.file)
	require.Empty(t, fileNames(t, dir))
	require.NoError(t, tx.Rollback())
	require.NoError(t, tmp.Close())
}

func TestTempDB_FileIsGone(t *testing.T) {
	for _, end := range []string{"rollback", "close"} {
		t.Run(end, func(t *testing.T) {
			dir := tempFilesIn(t)
			main, tmp := openTempOf(t, Options{CacheSize: 20})
			tx, _ := fillTemp(t, tmp, 2000)
			require.NotNil(t, tmp.pager.temp.file)
			if runtime.GOOS != "windows" {
				require.Empty(t, tmp.pager.temp.leftover)
				require.Empty(t, fileNames(t, dir))
			}
			if end == "rollback" {
				require.NoError(t, tx.Rollback())
			}
			require.NoError(t, tmp.Close())
			require.Nil(t, tmp.pager.temp.file)
			require.Empty(t, fileNames(t, dir))
			for _, name := range fileNames(t, filepath.Dir(main.path)) {
				require.NotContains(t, name, tempFilePrefix)
			}
		})
	}
}

func TestTempDB_InMemoryMain(t *testing.T) {
	dir := tempFilesIn(t)
	main, err := testOpen(t, "", Options{InMemory: true, CacheSize: 20})
	require.NoError(t, err)
	defer main.Close()
	tmp, err := main.openTemp(nil)
	require.NoError(t, err)
	defer tmp.Close()
	tx, ns := fillTemp(t, tmp, 2000)
	require.Nil(t, tmp.pager.temp)
	require.Empty(t, fileNames(t, dir))
	require.EqualValues(t, tmp.pager.dbSize.Load(), tmp.pager.writerCache.nPage)
	for i := range 2000 {
		key, want := tempRow(i, 1)
		got, err := tx.Get(ns, key)
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, got), "row %d", i)
	}
	require.NoError(t, tx.Rollback())
}

func TestTempDB_SpilledPagesAreSealed(t *testing.T) {
	for _, tc := range tempCodecs {
		t.Run(tc.name, func(t *testing.T) {
			tempFilesIn(t)
			opts := tc.opts
			opts.CacheSize = 20
			called := 0
			opts.OnIntegrityError = func(uint32, error) { called++ }
			main, tmp := openTempOf(t, opts)
			p := tmp.pager
			tx, ns := fillTemp(t, tmp, 2000)
			defer tx.Rollback()

			info, err := p.temp.file.Stat()
			require.NoError(t, err)
			data := make([]byte, info.Size())
			_, err = p.temp.file.ReadAt(data, 0)
			require.NoError(t, err)
			require.Equal(t, tc.name != "encrypted", bytes.Contains(data, []byte("of version 1")))

			switch tc.name {
			case "plain":
				require.Nil(t, p.codec)
				return
			case "encrypted":
				require.Same(t, main.pager.codec, p.codec)
			case "checksum":
				require.NotSame(t, main.pager.codec, p.codec)
				main.pager.codec.(*cksumCodec).SetVerify(false)
				require.True(t, p.codec.(*cksumCodec).VerifyOn())
			}
			// a byte of every spilled page is flipped
			for off := int(p.pageSize) + 300; off < len(data); off += int(p.pageSize) {
				_, err = p.temp.file.WriteAt([]byte{data[off] ^ 0xff}, int64(off))
				require.NoError(t, err)
			}
			key, _ := tempRow(0, 1)
			_, err = tx.Get(ns, key)
			require.ErrorIs(t, err, ErrPageIntegrity)
			require.Zero(t, called)
		})
	}
}

// The copy has the format of the database, and 5 for one whose header never
// recorded any: both have the index payload rule.
func TestTempDB_SchemaFormat(t *testing.T) {
	for _, format := range []uint32{0, 5, 6} {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, Options{SchemaFormat: max(format, minSchemaFormat)})
		require.NoError(t, err)
		require.NoError(t, db.Close())
		corruptByte(t, path, 47, byte(format))
		db, err = testOpen(t, path, Options{})
		require.NoError(t, err)
		require.Equal(t, format, db.SchemaFormat())
		tmp, err := db.openTemp(nil)
		require.NoError(t, err)
		require.Equal(t, max(format, minSchemaFormat), tmp.SchemaFormat())
		require.Equal(t, db.pager.leafLimits(), tmp.pager.leafLimits())
		require.NoError(t, tmp.Close())
		require.NoError(t, db.Close())
	}
}

// A database file that carries reserved bytes no codec of ours put there has
// no temporary database of the same usable size.
func TestTempDB_UsableSizeDiffers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := testOpen(t, path, Options{})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	corruptByte(t, path, 20, 8)
	db, err = testOpen(t, path, Options{})
	require.NoError(t, err)
	defer db.Close()
	_, err = db.openTemp(nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrCorrupt)
}
