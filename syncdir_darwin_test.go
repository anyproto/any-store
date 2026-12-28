package anystore

import (
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// On Darwin syncDir has to be F_FULLFSYNC: a plain fsync makes no name durable on
// APFS. Only a power cut shows that, but the automounter's directory tells the
// two calls apart: it takes a plain fsync and refuses F_FULLFSYNC with EINVAL.
func TestSyncDir_FullSyncOnDarwin(t *testing.T) {
	const dir = "/System/Volumes/Data/home"
	d, err := os.Open(dir)
	if err != nil {
		t.Skip(err)
	}
	defer d.Close()
	_, _, full := syscall.Syscall(syscall.SYS_FCNTL, d.Fd(), syscall.F_FULLFSYNC, 0)
	if syscall.Fsync(int(d.Fd())) != nil || full != syscall.EINVAL {
		t.Skip("the two syncs do not differ on " + dir)
	}
	require.ErrorIs(t, syncDir(dir+"/f"), syscall.EINVAL)
}
