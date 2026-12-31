package btree

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const lockPeerEnv = "TEST_DBLOCK_PEER_PATH"

// lockPeer is another process that asks for the DB-file lock of a file. Another
// descriptor of the test's own process would not do: a record lock does not meet
// the locks of its process, and the close of the descriptor would drop them.
type lockPeer struct {
	t   testing.TB
	pid int
	in  io.WriteCloser
	out *bufio.Reader
	cmd *exec.Cmd
}

// ask makes the peer call a method of dbLock and returns nil or ErrBusy.
func (p *lockPeer) ask(method string) error {
	p.t.Helper()
	_, err := fmt.Fprintln(p.in, method)
	require.NoError(p.t, err)
	answer, err := p.out.ReadString('\n')
	require.NoError(p.t, err, "the peer is gone")
	switch answer = strings.TrimSpace(answer); answer {
	case "done":
		return nil
	case "busy":
		return ErrBusy
	}
	p.t.Fatalf("%s in the peer: %s", method, answer)
	return nil
}

func (p *lockPeer) shared() error    { p.t.Helper(); return p.ask("shared") }
func (p *lockPeer) exclusive() error { p.t.Helper(); return p.ask("exclusive") }

// unlock asks for the lock's release, which is never refused.
func (p *lockPeer) unlock() { p.t.Helper(); require.NoError(p.t, p.ask("unlock")) }

// stop ends the peer's process, and with it its lock.
func (p *lockPeer) stop() {
	if p.cmd != nil {
		_ = p.in.Close()
		_ = p.cmd.Wait()
		p.cmd = nil
	}
}

// startLockPeer starts a peer that has the file at path open and no lock on it.
func startLockPeer(t testing.TB, path string) *lockPeer {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDBLockPeer_Child$", "-test.timeout=120s")
	cmd.Env = append(os.Environ(), lockPeerEnv+"="+path)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	p := &lockPeer{t: t, pid: cmd.Process.Pid, in: in, out: bufio.NewReader(out), cmd: cmd}
	t.Cleanup(p.stop)
	require.NoError(t, p.ask("open"))
	return p
}

// TestDBLockPeer_Child is the process of a lockPeer.
func TestDBLockPeer_Child(t *testing.T) {
	path := os.Getenv(lockPeerEnv)
	if path == "" {
		t.Skip("run by startLockPeer")
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		switch in.Text() {
		case "shared":
			err = dbLock.shared(f)
		case "exclusive":
			err = dbLock.exclusive(f)
		case "unlock":
			err = dbLock.unlock(f)
		}
		switch {
		case err == nil:
			fmt.Println("done")
		case errors.Is(err, ErrBusy):
			fmt.Println("busy")
		default:
			fmt.Println(err)
		}
	}
}
