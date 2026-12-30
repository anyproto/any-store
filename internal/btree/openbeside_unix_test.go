//go:build unix

package btree

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// A link at the name of the journal, the log or the log's index is not followed: what
// would be written through it stands beside another database, which would take it for its
// own.
func TestOpen_LinkBesideTheDatabase(t *testing.T) {
	const wal, shm = "-wal", "-wal-shm"
	for _, tc := range []struct {
		name, suffix string
		exists       bool   // the database has content
		target       []byte // what the link leads to, nil for nothing
		refused      bool
	}{
		{"new, journal, to nothing", creationJournalSuffix, false, nil, true},
		{"new, journal, to a file", creationJournalSuffix, false, []byte("x"), false},
		{"new, log, to nothing", wal, false, nil, false},
		{"journal, to nothing", creationJournalSuffix, true, nil, false},
		{"journal, to a hot one", creationJournalSuffix, true, creationJournalHdr(DefaultPageSize), true},
		{"log, to nothing", wal, true, nil, true},
		{"log, to a file", wal, true, []byte{}, true},
		{"index, to nothing", shm, true, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, other := t.TempDir(), t.TempDir()
			path, target := filepath.Join(dir, "a.db"), filepath.Join(other, "b.db"+tc.suffix)
			if tc.exists {
				writeLinkTestRow(t, path)
			}
			before, err := os.ReadFile(path)
			require.Equal(t, tc.exists, err == nil)
			if tc.target != nil {
				require.NoError(t, os.WriteFile(target, tc.target, 0o600))
			}
			_ = os.Remove(path + tc.suffix) // a closed database can leave its log, empty
			require.NoError(t, os.Symlink(target, path+tc.suffix))

			db, err := Open(path, DefaultOptions())
			if tc.suffix == shm && err == nil && db.pager.inProcess {
				require.NoError(t, db.Close())
				t.Skip("the index of the log is in memory here")
			}
			if tc.refused {
				require.ErrorIs(t, err, syscall.ELOOP)
				after, _ := os.ReadFile(path)
				require.Equal(t, string(before), string(after))
			} else {
				require.NoError(t, err)
				require.NoError(t, db.Close())
				writeLinkTestRow(t, path)
			}
			content, err := os.ReadFile(target)
			require.Equal(t, tc.target != nil, err == nil, "the link was followed")
			require.Equal(t, string(tc.target), string(content), "the link was followed")

			_ = os.Remove(path + tc.suffix)
			writeLinkTestRow(t, path) // nothing of the refused open is in the way
		})
	}
}

func writeLinkTestRow(t *testing.T, path string) {
	db, err := Open(path, DefaultOptions())
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("rows")
	if err != nil {
		ns, err = tx.CreateNamespace("rows")
	}
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, []byte("k"), []byte("v")))
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
}
