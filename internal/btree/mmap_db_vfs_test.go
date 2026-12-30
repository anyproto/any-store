//go:build vfs && (linux || darwin) && (amd64 || arm64)

package btree

import (
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sizedFile counts how often it is asked for its size.
type sizedFile struct {
	File
	asked *atomic.Int64
}

func (f sizedFile) Stat() (os.FileInfo, error) {
	f.asked.Add(1)
	return f.File.Stat()
}

// A file that is not the system's own has no descriptor to map: it is asked for
// nothing, and every read goes to its ReadAt. Several readers find that out at
// once.
func TestDBMmap_CustomFileIsNotMapped(t *testing.T) {
	opts := Options{MmapSize: 64 << 20, DisableAutoCheckpoint: true, CacheSize: 20}
	db, want := holedFile(t, opts, 200)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	path := db.Path()
	require.NoError(t, db.Close())

	var asked atomic.Int64
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil || name != path {
			return f, err
		}
		return sizedFile{f, &asked}, nil
	}})
	t.Cleanup(ResetVFS)
	maps := countDBMaps(t, nil)
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.True(t, db.pager.dbMmap.mayHold(1), "nothing was read yet")
	var readers sync.WaitGroup
	for range 3 {
		tx := beginRead(t, db)
		readers.Go(func() {
			assert.NoError(t, tx.IntegrityCheck())
			_ = tx.Rollback()
		})
	}
	readers.Wait()
	require.False(t, db.pager.dbMmap.mayHold(1))
	requireNow(t, db, want)

	m := newDBMmap(db.pager.file, opts.MmapSize)
	asked.Store(0)
	require.NoError(t, m.remap(1))
	require.Zero(t, asked.Load())
	require.False(t, m.mayHold(1))
	require.Zero(t, maps.Load())
}
