//go:build (linux || darwin) && (amd64 || arm64)

package anystore_test

// VacuumInto beside other processes: whose the files at its path are, and what
// its busy errors match.

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

const intoPeerEnv = "ANYSTORE_TEST_INTO_PEER"

// intoPeer is what the other process of these tests does: it says "ready" when
// it is where it is to be with the database at path, and goes on when its input
// ends.
func intoPeer(t *testing.T, path string) {
	ctx := context.Background()
	ready := func() { fmt.Println("ready") }
	hold := func() {
		ready()
		_, _ = bufio.NewReader(os.Stdin).ReadByte()
	}
	what := os.Getenv(intoPeerEnv)
	switch what {
	case "open it too late":
		wait := sync.OnceFunc(hold)
		btree.SetTestOpenStageHook(func(_, stage string) {
			if stage == "db-lock-busy" {
				wait()
			}
		})
		_, err := anystore.Open(ctx, path, nil)
		require.ErrorIs(t, err, anystore.ErrDatabaseMoved)
		return
	case "open it", "have it open":
		waits := sync.OnceFunc(ready)
		btree.SetTestOpenStageHook(func(_, stage string) {
			if stage == "db-lock-busy" {
				waits()
			}
		})
		db, err := anystore.Open(ctx, path, nil)
		require.NoError(t, err)
		if what == "have it open" {
			hold()
		}
		c, err := db.OpenCollection(ctx, "c")
		require.NoError(t, err)
		it, err := c.Find(nil).Iter(ctx)
		require.NoError(t, err)
		n := 0
		for it.Next() {
			_, err := it.Doc()
			require.NoError(t, err)
			n++
		}
		require.NoError(t, it.Close())
		require.Equal(t, 200, n)
		require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":"of the peer"}`)))
		require.NoError(t, db.Close())
		return
	}
	src, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "src.db"), nil)
	require.NoError(t, err)
	c, err := src.CreateCollection(ctx, "peer")
	require.NoError(t, err)
	require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
	ending, cancel := context.WithCancel(ctx)
	defer cancel()
	btree.SetTestOpenStageHook(func(p, stage string) {
		switch {
		case filepath.Base(p) != filepath.Base(path):
		case what == "in its copy" && stage == "filled":
			hold()
		case what == "failed" && stage == "journal-opened":
			cancel()
		}
	})
	err = src.VacuumInto(ending, path)
	if what == "failed" {
		require.ErrorIs(t, err, context.Canceled)
	} else {
		require.NoError(t, err)
	}
	if what != "in its copy" {
		hold()
	}
	require.NoError(t, src.Close())
}

// startIntoPeer starts the other process, which runs the test again, and waits
// until it is ready.
func startIntoPeer(t *testing.T, what, path string) (end func()) {
	t.Helper()
	test, _, _ := strings.Cut(t.Name(), "/")
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), intoPeerEnv+"="+what, publicPeerEnv+"="+path)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	line, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "ready\n", line)
	return func() {
		require.NoError(t, stdin.Close())
		require.NoError(t, cmd.Wait())
	}
}

// Two processes and one path, which this one finds free. The other is in the middle
// of its copy when this one opens the file: this one waits, and finds the copy or
// gives up. Or the other one is done with it by then, or has failed.
func TestVacuumIntoPublic_TwoProcesses(t *testing.T) {
	if path := os.Getenv(publicPeerEnv); path != "" {
		intoPeer(t, path)
		return
	}
	for _, tt := range []struct {
		name, peer string
		ends       bool // the other one's copy, while this one waits
		want       error
	}{
		{"in its copy", "in its copy", false, anystore.ErrBusy},
		{"in its copy, and it ends", "in its copy", true, anystore.ErrDestinationExists},
		{"done", "done", false, anystore.ErrDestinationExists},
		{"failed", "failed", false, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			db := openPublicDB(t, nil)
			path := filepath.Join(t.TempDir(), "copy.db")
			var start, end func()
			start = sync.OnceFunc(func() {
				require.NoFileExists(t, path)
				end = sync.OnceFunc(startIntoPeer(t, tt.peer, path))
			})
			btree.SetTestOpenStageHook(func(p, stage string) {
				switch {
				case filepath.Base(p) != filepath.Base(path):
				case stage == "before-lock":
					start()
				case stage == "db-lock-busy" && tt.ends:
					end()
				}
			})
			defer btree.SetTestOpenStageHook(nil)
			err := db.VacuumInto(ctx, path)
			btree.SetTestOpenStageHook(nil)
			end()
			if tt.want == nil {
				require.NoError(t, err)
				requireBackupOf(t, path, 200)
				return
			}
			require.ErrorIs(t, err, tt.want)
			of, err := anystore.Open(ctx, path, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, of.Close()) }()
			names, err := of.GetCollectionNames(ctx)
			require.NoError(t, err)
			require.Equal(t, []string{"peer"}, names)
			require.NoError(t, of.IntegrityCheck(ctx))
		})
	}
}

// A named pipe is refused by the look: the open would wait for its other end.
func TestVacuumIntoPublic_NamedPipe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipe")
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	require.ErrorIs(t, openPublicDB(t, nil).VacuumInto(context.Background(), path), anystore.ErrDestinationExists)
}

// A process that opens the path while the copy is written waits, and has all of it
// then. It is a database like any other for that process, also when the call has not
// returned yet.
func TestVacuumIntoPublic_PeerOpensTheOutput(t *testing.T) {
	if path := os.Getenv(publicPeerEnv); path != "" {
		intoPeer(t, path)
		return
	}
	for _, at := range []string{"journal-opened", "filled", "journal-deleted"} {
		t.Run(at, func(t *testing.T) {
			db := openPublicDB(t, nil)
			path := filepath.Join(t.TempDir(), "copy.db")
			var end func()
			btree.SetTestOpenStageHook(func(p, stage string) {
				if filepath.Base(p) == filepath.Base(path) && stage == at {
					end = startIntoPeer(t, "open it", path)
				}
			})
			defer btree.SetTestOpenStageHook(nil)
			require.NoError(t, db.VacuumInto(context.Background(), path))
			btree.SetTestOpenStageHook(nil)
			end()
			requireBackupOf(t, path, 201)
		})
	}
}

// A process waits for the copy, which gets another name as soon as it is done, and the
// next one is made at the path. The process has the first one's file, and does not go
// on with it and the log of the second: its open fails, and both are as they were.
func TestVacuumIntoPublic_CopyRenamedUnderAWaitingOpen(t *testing.T) {
	if path := os.Getenv(publicPeerEnv); path != "" {
		intoPeer(t, path)
		return
	}
	ctx := context.Background()
	db := openPublicDB(t, nil)
	path := filepath.Join(t.TempDir(), "copy.db")
	var end func()
	btree.SetTestOpenStageHook(func(p, stage string) {
		if filepath.Base(p) == filepath.Base(path) && stage == "filled" && end == nil {
			end = startIntoPeer(t, "open it too late", path)
		}
	})
	defer btree.SetTestOpenStageHook(nil)
	require.NoError(t, db.VacuumInto(ctx, path))
	require.NoError(t, os.Rename(path, path+".first"))
	c, err := db.OpenCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":200}`)))
	require.NoError(t, db.VacuumInto(ctx, path))
	end()
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	entries = slices.DeleteFunc(entries, func(e os.DirEntry) bool { return strings.HasPrefix(e.Name(), "._") }) // of macOS, on FAT and exFAT
	require.Len(t, entries, 2)
	requireBackupOf(t, path+".first", 200)
	requireBackupOf(t, path, 201)
}

// Another process has the copy open when it gets another name. The path is free
// then, although the log and the wal-index are still there: the next copy is whole,
// and the other process goes on with the first one.
func TestVacuumIntoPublic_CopyRenamedUnderAPeer(t *testing.T) {
	if path := os.Getenv(publicPeerEnv); path != "" {
		intoPeer(t, path)
		return
	}
	ctx := context.Background()
	db := openPublicDB(t, nil)
	path := filepath.Join(t.TempDir(), "copy.db")
	require.NoError(t, db.VacuumInto(ctx, path))
	end := startIntoPeer(t, "have it open", path)
	require.NoError(t, os.Rename(path, path+".first"))
	require.FileExists(t, path+"-wal-shm")

	c, err := db.OpenCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":200}`)))
	require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(`{"id":201}`)))
	require.NoError(t, db.VacuumInto(ctx, path))
	requireBackupOf(t, path, 202)
	end()
	requireBackupOf(t, path, 202)
}

// Every busy error of the source's read begin is ErrBusy, and a wal-index of
// another version is the source's refusal. None of them leaves a file.
func TestVacuumIntoPublic_BusyAndVersion(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "copy.db")

	db := openPublicDB(t, nil)
	seam := anystore.BtreeOf(db).TestSeam()
	seam.SetBusyTimeout(budget)
	restore := seam.TearHeader()
	unlockWrite, err := seam.Lock("write")
	require.NoError(t, err)
	unlockRecover, err := seam.Lock("recover")
	require.NoError(t, err)
	err = db.VacuumInto(ctx, path)
	restore()
	unlockRecover()
	unlockWrite()
	require.ErrorIs(t, err, btree.ErrBusyRecovery)
	require.ErrorIs(t, err, anystore.ErrBusy)
	require.NoFileExists(t, path)

	for _, delta := range []int{1, -1} {
		db := openPublicDB(t, nil)
		anystore.BtreeOf(db).TestSeam().PublishIndexVersion(delta)
		err := db.VacuumInto(ctx, path)
		require.ErrorIs(t, err, btree.ErrWALVersion)
		require.ErrorIs(t, err, anystore.ErrIncompatibleVersion)
		require.NoFileExists(t, path)
	}
}
