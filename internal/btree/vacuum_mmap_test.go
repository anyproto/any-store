//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A checkpoint after a vacuum cuts the file under a mapping of all of it. The
// usable size of the mapping is that of the file from then on, before the file is
// synced, and follows it when the database grows. Readers go on all the time.
func TestVacuum_Mmap(t *testing.T) {
	tempFilesIn(t)
	for _, inProcess := range []bool{false, true} {
		opts := Options{InProcess: inProcess, Checksum: true, MmapSize: 64 << 20, DisableAutoCheckpoint: true, CacheSize: 20}
		db, want := holedFile(t, opts, 600)
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		requireNow(t, db, want)
		m, file := db.pager.dbMmap, db.Path()
		usable := func() int64 {
			m.mu.RLock()
			defer m.mu.RUnlock()
			return int64(len(m.region))
		}
		full := fileSize(t, file)
		require.NoError(t, m.remap(full))
		require.Equal(t, full, usable())

		cut := 0
		lower := db.pager.wal.onTruncate
		db.pager.wal.onTruncate = func(size int64) {
			cut++
			require.Equal(t, fileSize(t, file), size)
			require.Less(t, 2*size, full)
			require.Equal(t, full, usable())
			lower(size)
			require.Equal(t, size, usable())
			require.EqualValues(t, full, len(m.mapped))
		}
		vacuum(t, db)
		require.Equal(t, full, usable())
		requireNow(t, db, want)
		require.NoError(t, db.Checkpoint(CheckpointPassive))
		require.Equal(t, 1, cut)
		small := usable()
		require.Equal(t, fileSize(t, file), small)
		requireNow(t, db, want)
		db.pager.wal.onTruncate = lower

		ctx, cancel := context.WithCancel(context.Background())
		var readers sync.WaitGroup
		defer readers.Wait()
		defer cancel()
		for range 3 {
			readers.Go(func() {
				for ctx.Err() == nil {
					tx, err := db.BeginRead()
					if !assert.NoError(t, err) {
						return
					}
					assert.NoError(t, tx.IntegrityCheck())
					_ = tx.Rollback()
				}
			})
		}
		rows := lastRows(300, 5000)
		for range 4 {
			putRows(t, db, "a", rows...)
			grown := want.with("a", rows...)
			requireNow(t, db, grown)
			require.NoError(t, checkpointAll(db))
			requireNow(t, db, grown)
			require.Greater(t, usable(), small+1<<20)
			tx := beginWrite(t, db)
			ns, err := tx.GetNamespace("a")
			require.NoError(t, err)
			for _, r := range rows {
				require.NoError(t, tx.Delete(ns, r.key))
			}
			require.NoError(t, tx.Commit())
			vacuum(t, db)
			require.NoError(t, checkpointAll(db))
			requireNow(t, db, want)
			require.LessOrEqual(t, usable(), fileSize(t, file))
		}
		cancel()
		readers.Wait()
		require.NoError(t, m.unmap())
		requireNow(t, db, want)
	}
}

// checkpointAll checkpoints until the whole log is in the file, which readers
// that come and go can put off.
func checkpointAll(db *DB) (err error) {
	for range 100 {
		if err = db.Checkpoint(CheckpointFull); !errors.Is(err, ErrBusy) {
			return err
		}
	}
	return err
}
