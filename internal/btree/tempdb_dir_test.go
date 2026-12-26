//go:build !vfs && unix

package btree

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestTempDB_Directory takes the directory TMPDIR names if a file can be
// created there, and the next one on the list if not.
func TestTempDB_Directory(t *testing.T) {
	base := t.TempDir()
	usable := filepath.Join(base, "usable")
	require.NoError(t, os.Mkdir(usable, 0o755))
	readOnly := filepath.Join(base, "read-only")
	require.NoError(t, os.Mkdir(readOnly, 0o555))
	file := filepath.Join(base, "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))

	for _, tc := range []struct{ name, dir, want string }{
		{"usable", usable, usable},
		{"unset", "", "/var/tmp"},
		{"missing", filepath.Join(base, "missing"), "/var/tmp"},
		{"read-only", readOnly, "/var/tmp"},
		{"a file", file, "/var/tmp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.dir == readOnly && os.Getuid() == 0 {
				t.Skip("root writes to a read-only directory")
			}
			t.Setenv("TMPDIR", tc.dir)
			f, leftover, err := openTempFile(filepath.Join(base, "test.db"))
			require.NoError(t, err)
			defer f.Close()
			require.Equal(t, tc.want, filepath.Dir(f.Name()))
			require.Empty(t, leftover)
			_, err = os.Lstat(f.Name())
			require.ErrorIs(t, err, os.ErrNotExist)
			info, err := f.Stat()
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		})
	}
}
