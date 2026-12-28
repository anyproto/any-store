//go:build unix

package anystore

import (
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, syncDir(filepath.Join(dir, "f")))
	require.ErrorIs(t, syncDir(filepath.Join(dir, "missing", "f")), fs.ErrNotExist)
}
