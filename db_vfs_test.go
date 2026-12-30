//go:build vfs

package anystore

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Stats counts the catalog or fails: a seek that fails is not a catalog
// without collections.
func TestReadFault_Stats(t *testing.T) {
	sh := ddlShape{fts: true}
	eachReadFault(t, sh.build, func(t *testing.T, db DB, rf *readFaults) {
		var stats DBStats
		err := rf.during(func() (err error) {
			stats, err = db.Stats(ctx)
			return err
		})
		if err != nil {
			require.ErrorIs(t, err, errInjectedRead)
			require.Zero(t, stats)
			return
		}
		assert.Equal(t, 151, stats.CollectionsCount, "fault fired: %v", rf.fired.Load())
		assert.Equal(t, 303, stats.IndexesCount, "fault fired: %v", rf.fired.Load())
	})
}

// EnsureIndex of an index the collection has finds its catalog record or
// fails: a read of the record that fails is not an index to create. Before
// the fix it went on to register the index again over its record and
// failed on the namespace that exists, with an error that names neither.
func TestReadFault_EnsureIndexExisting(t *testing.T) {
	sh := ddlShape{fts: true}
	var before []string
	build := func(t *testing.T, db DB) {
		sh.build(t, db)
		before = catalogState(t, db)
	}
	eachReadFault(t, build, func(t *testing.T, db DB, rf *readFaults) {
		coll, err := db.OpenCollection(ctx, "docs")
		require.NoError(t, err)
		err = rf.during(func() error {
			return coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"email"}, Unique: true})
		})
		if err != nil {
			require.ErrorIs(t, err, errInjectedRead)
		}
		check := func(db DB) {
			assertState(t, before, catalogState(t, db), "EnsureIndex of an existing index changed the catalog")
			sh.intact(t, db, "docs")
		}
		check(db)
		check(reopened(t, db, rf))
	})
}

// IntegrityCheck reports a catalog it cannot list: a seek that fails is not
// a catalog without collections, and the check is not clean.
func TestReadFault_IntegrityCheck(t *testing.T) {
	listReads := 0
	eachReadFault(t, ddlShape{fts: true}.build, func(t *testing.T, db DB, rf *readFaults) {
		err := rf.during(func() error { return db.IntegrityCheck(ctx) })
		if rf.firedIn("(*db).listCollectionNames") {
			listReads++
			require.ErrorIs(t, err, errInjectedRead, "the catalog read failed and the check is clean")
		}
	})
	require.NotZero(t, listReads, "no run failed a read of the catalog listing")
}

// The new file is removed before the call has created a database in it. The call
// fails, creates nothing, and succeeds when it is made again.
func TestOpenAndBackup_FileMoved(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a file has no identity there")
	}
	source := newFixture(t)
	for name, call := range map[string]func(path string) error{
		"Open": func(path string) error {
			db, err := Open(ctx, path, nil)
			if err != nil {
				return err
			}
			return db.Close()
		},
		"Backup": func(path string) error { return source.Backup(ctx, path) },
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "new.db")
			removed := false
			SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
				f, err := os.OpenFile(name, flag, perm)
				if err == nil && name == path && flag&os.O_CREATE != 0 && !removed {
					removed = true
					err = os.Remove(name)
				}
				return f, err
			}})
			defer ResetVFS()
			err := call(path)
			require.ErrorIs(t, err, ErrDatabaseMoved)
			require.NotErrorIs(t, err, ErrCorrupt)
			files, err := os.ReadDir(filepath.Dir(path))
			require.NoError(t, err)
			require.Empty(t, files)
			require.NoError(t, call(path))
		})
	}
}
