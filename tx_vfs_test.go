//go:build vfs

package anystore

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
)

// rollbackFaultFile fails the reads the b-tree makes while it rolls a
// savepoint back, with an error or a panic.
type rollbackFaultFile struct {
	File
	armed, fired *atomic.Bool
	panics       bool
}

func (f *rollbackFaultFile) ReadAt(b []byte, off int64) (int, error) {
	if f.armed.Load() && strings.Contains(string(debug.Stack()), ").RollbackToSavepoint(") {
		f.fired.Store(true)
		if f.panics {
			panic(errInjectedRead)
		}
		return 0, errInjectedRead
	}
	return f.File.ReadAt(b, off)
}

// The rollback of a failed write's savepoint reads a page: it saves the key
// an open iterator stands on, which spills to an overflow page the cache
// holds no more. The read fails, and the B-tree keeps what the write stored
// before it failed: document 2, and document 3 without its unique entry. The
// transaction fails with it; the next one finds the file as it was.
func TestReadFault_SavepointRollback(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	random := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = "0123456789abcdef"[rng.Intn(16)]
		}
		return string(b)
	}
	image := buildImage(t, func(t *testing.T, db DB) {
		long, err := db.CreateCollection(ctx, "long")
		require.NoError(t, err)
		for i := range 20 {
			require.NoError(t, long.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":"%03d%s","p":%q}`, i, random(3000), random(5000)))))
		}
		c, err := db.CreateCollection(ctx, "c")
		require.NoError(t, err)
		require.NoError(t, c.EnsureIndex(ctx, IndexInfo{Fields: []string{"u"}, Unique: true}))
		require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":1,"u":"x"}`)))
	})

	for _, panics := range []bool{false, true} {
		for _, end := range []string{"commit", "rollback"} {
			t.Run(fmt.Sprintf("panics=%v/%s", panics, end), func(t *testing.T) {
				rng.Seed(2) // the same documents when it runs alone
				var armed, fired atomic.Bool
				path := filepath.Join(t.TempDir(), "copy.db")
				require.NoError(t, os.WriteFile(path, image, 0o600))
				SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
					f, err := os.OpenFile(name, flag, perm)
					if err != nil {
						return nil, err
					}
					return &rollbackFaultFile{File: f, armed: &armed, fired: &fired, panics: panics}, nil
				}})
				t.Cleanup(ResetVFS)
				db, err := Open(ctx, path, &Config{CacheSize: 10})
				require.NoError(t, err)
				defer func() { assert.NoError(t, db.Close()) }()
				long, err := db.OpenCollection(ctx, "long")
				require.NoError(t, err)
				c, err := db.OpenCollection(ctx, "c")
				require.NoError(t, err)

				tx, err := db.WriteTx(ctx)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				it, err := long.Find(nil).Iter(tx.Context())
				require.NoError(t, err)
				require.True(t, it.Next())
				// More pages than the cache holds.
				for i := range 100 {
					require.NoError(t, c.Insert(tx.Context(), anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"u":"u%d","p":%q}`, 100+i, i, random(1500)))))
				}

				insert := func() error {
					armed.Store(true)
					defer armed.Store(false)
					return c.Insert(tx.Context(), anyenc.MustParseJson(`{"id":2,"u":"y"}`), anyenc.MustParseJson(`{"id":3,"u":"x"}`))
				}
				want := errInjectedRead
				if panics {
					want = errSavepointRollbackPanicked
					require.PanicsWithValue(t, errInjectedRead, func() { _ = insert() })
				} else {
					require.ErrorIs(t, insert(), ErrUniqueConstraint)
				}
				require.True(t, fired.Load(), "setup: the rollback read a page")

				_, err = c.FindId(tx.Context(), 1)
				assert.ErrorIs(t, err, want)
				assert.False(t, it.Next())
				assert.ErrorIs(t, it.Err(), want)
				assert.NoError(t, it.Close())
				if end == "commit" {
					assert.ErrorIs(t, tx.Commit(), want)
				} else {
					assert.NoError(t, tx.Rollback())
				}

				for _, id := range []int{2, 3, 100} {
					_, err = c.FindId(ctx, id)
					assert.ErrorIs(t, err, ErrDocNotFound, "document %d", id)
				}
				assertCollCount(t, c, 1)
				assertIndexLen(t, c.GetIndexes()[0], 1)
				require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":2,"u":"y"}`)), "the next transaction starts clean")
				assertCollCount(t, c, 2)
				assertIndexLen(t, c.GetIndexes()[0], 2)
				assert.NoError(t, db.IntegrityCheck(ctx))
			})
		}
	}
}
