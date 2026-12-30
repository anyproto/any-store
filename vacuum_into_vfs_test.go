//go:build vfs

package anystore

// VacuumInto over files whose calls are counted, that are busy, and that a VFS keeps
// elsewhere. Each of its calls fails in the tests of internal/btree.

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// A call has the file of another one open when that one's files are removed, or its
// finished copy is renamed, and a third call begins at path. The journal there is the
// third call's, at whatever stage it is: the first one ends, and has removed nothing.
// The third copy is there afterwards, and so is the renamed one.
func TestVacuumInto_RemovedUnderTheOpen(t *testing.T) {
	needsOpenFileRemoved(t)
	sources := make([]*fixture, 3)
	for i, name := range []string{"first", "second", "third"} {
		sources[i] = newFixture(t)
		padded(t, sources[i], name)
	}
	for _, step := range []string{"journal-opened", "filled", "journal-deleted", "done"} {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/renamed=%v", step, renamed), func(t *testing.T) {
				dir := t.TempDir()
				path, moved := filepath.Join(dir, "copy.db"), filepath.Join(dir, "moved.db")
				var used []string // the names that the first call uses after its open of path
				at := ""          // the call that runs
				reached, resume, third := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				stop := func(s string) {
					if at == "third" && s == step {
						at = "first"
						close(reached)
						<-resume
					}
				}
				SetVFS(VFS{
					OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
						if at == "first" && strings.HasPrefix(name, path) {
							used = append(used, name)
						}
						if at == "" && name == path && flag&os.O_CREATE != 0 {
							at = "second"
							require.NoError(t, sources[1].VacuumInto(ctx, path))
							f, err := os.OpenFile(name, flag, perm)
							require.NoError(t, err)
							if renamed {
								require.NoError(t, os.Rename(path, moved))
							}
							require.NoError(t, os.RemoveAll(path))
							at = "third"
							go func() {
								third <- sources[2].VacuumInto(ctx, path)
								stop("done")
							}()
							<-reached
							return f, nil
						}
						return os.OpenFile(name, flag, perm)
					},
					Remove: func(name string) error {
						if at == "first" && strings.HasPrefix(name, path) {
							used = append(used, "removed "+name)
						}
						return os.Remove(name)
					},
				})
				defer ResetVFS()
				btree.SetTestOpenStageHook(func(_, s string) { stop(s) })
				defer btree.SetTestOpenStageHook(nil)

				err := sources[0].VacuumInto(ctx, path)
				at = "end"
				close(resume)
				require.NoError(t, <-third)
				require.ErrorIs(t, err, ErrDestinationExists)
				require.NotErrorIs(t, err, ErrDatabaseMoved, "which says to make the call again")
				require.Subset(t, []string{path, path + "-journal"}, used)
				ResetVFS()
				require.Subset(t, []string{"copy.db", "moved.db"}, slices.Collect(maps.Keys(dirFiles(t, dir))))
				requireCopy(t, path, "third")
				if renamed {
					requireCopy(t, moved, "second")
				}
			})
		}
	}
}

// An open of the output that finds a lock busy, as one that another process holds, is
// ErrBusy.
func TestVacuumInto_BusyOpen(t *testing.T) {
	fx := newFixture(t)
	padded(t, fx, "a", "b")
	path := filepath.Join(t.TempDir(), "copy.db")
	SetVFS(VFS{OpenFile: func(file string, flag int, perm os.FileMode) (File, error) {
		if file == path && flag&os.O_CREATE != 0 {
			return nil, fmt.Errorf("a lock: %w", btree.ErrBusy)
		}
		return os.OpenFile(file, flag, perm)
	}})
	defer ResetVFS()
	err := fx.VacuumInto(ctx, path)
	require.ErrorIs(t, err, ErrBusy)
	require.NotErrorIs(t, err, ErrDestinationExists)
}

// The copy is synced whatever Config.CommitSync says: the journal before the first
// page is written, and all pages before the commit, the removal of the journal, or its
// truncation where the platform syncs no directory.
func TestVacuumInto_Syncs(t *testing.T) {
	for _, conf := range []Config{{CommitSync: true}, {}, {InMemory: true}} {
		fx := newFixture(t, &conf)
		padded(t, fx, "a", "b")
		path := filepath.Join(t.TempDir(), "copy.db")
		var calls []string
		call := func(what, name string) {
			if suffix, ours := strings.CutPrefix(name, path); ours {
				if c := what + suffix; len(calls) == 0 || calls[len(calls)-1] != c {
					calls = append(calls, c)
				}
			}
		}
		SetVFS(VFS{
			OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
				f, err := os.OpenFile(name, flag, perm)
				if err != nil {
					return nil, err
				}
				return &tracedFile{f, name, call}, nil
			},
			Remove: func(name string) error {
				call("remove", name)
				return os.Remove(name)
			},
			Fdatasync: func(f File) error {
				call("sync", f.(*tracedFile).name)
				return nil
			},
		})
		err := fx.VacuumInto(ctx, path)
		ResetVFS()
		require.NoError(t, err)
		i := slices.Index(calls, "write-journal")
		want := []string{"write-journal", "sync-journal", "write", "sync"}
		switch runtime.GOOS {
		case "windows", "js", "wasip1": // the removal cannot be synced (dirSyncs of internal/btree)
			want = append(want, "truncate-journal", "sync-journal")
		}
		require.Equal(t, append(want, "remove-journal"), calls[i:], "%v", calls)
	}
}

// A call on the file of the copy, or on its journal, fails: no space on the disk, for
// one. The error is that of the file, and no damage. The database is as it was, and the
// next call makes the copy.
func TestVacuumInto_OutputFault(t *testing.T) {
	fx := newFixture(t)
	c := padded(t, fx, "a", "b")
	cookie := schemaCookie(t, fx)
	errDisk := errors.New("no space on the disk")
	for _, fails := range []string{"open", "open-journal", "write-journal", "sync-journal", "write", "sync", "remove-journal"} {
		t.Run(fails, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "copy.db")
			call := func(what, name string) error {
				if suffix, ours := strings.CutPrefix(name, path); ours && what+suffix == fails {
					fails = ""
					return errDisk
				}
				return nil
			}
			SetVFS(VFS{
				OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
					if flag&os.O_CREATE != 0 {
						if err := call("open", name); err != nil {
							return nil, err
						}
					}
					f, err := os.OpenFile(name, flag, perm)
					if err != nil {
						return nil, err
					}
					return &failingFile{f, name, call}, nil
				},
				Remove: func(name string) error {
					if err := call("remove", name); err != nil {
						return err
					}
					return os.Remove(name)
				},
				Fdatasync: func(f File) error { return call("sync", f.(*failingFile).name) },
			})
			defer ResetVFS()
			err := fx.VacuumInto(ctx, path)
			require.ErrorIs(t, err, errDisk)
			for _, other := range []error{ErrCorrupt, ErrDestinationExists, ErrBusy, ErrDBAlreadyOpen} {
				require.NotErrorIs(t, err, other)
			}
			require.Equal(t, cookie, schemaCookie(t, fx))
			insertID(ctx, t, c[0], "after")
			require.NoError(t, c[0].DeleteId(ctx, "after"))
			require.NoError(t, fx.VacuumInto(ctx, path))
			requireCopy(t, path, "a", "b")
		})
	}
}

// failingFile asks call before every write.
type failingFile struct {
	File
	name string
	call func(what, name string) error
}

func (f *failingFile) WriteAt(b []byte, off int64) (int, error) {
	if err := f.call("write", f.name); err != nil {
		return 0, err
	}
	return f.File.WriteAt(b, off)
}

// tracedFile tells call of every write and truncate.
type tracedFile struct {
	File
	name string
	call func(what, name string)
}

func (f *tracedFile) WriteAt(b []byte, off int64) (int, error) {
	f.call("write", f.name)
	return f.File.WriteAt(b, off)
}

func (f *tracedFile) Truncate(size int64) error {
	f.call("truncate", f.name)
	return f.File.Truncate(size)
}

// Every look at path is the VFS's, wherever it keeps the file: one that is there
// is refused, and the copy is made there.
func TestVacuumInto_VFS(t *testing.T) {
	fx := newFixture(t)
	padded(t, fx, "a", "b")
	kept := t.TempDir()
	name := filepath.Join(t.TempDir(), "copy.db")
	at := func(path string) string {
		if strings.HasPrefix(path, name) {
			return filepath.Join(kept, filepath.Base(path))
		}
		return path
	}
	SetVFS(VFS{
		OpenFile: func(path string, flag int, perm os.FileMode) (File, error) { return os.OpenFile(at(path), flag, perm) },
		Remove:   func(path string) error { return os.Remove(at(path)) },
	})
	defer ResetVFS()
	require.NoError(t, os.WriteFile(at(name), []byte("x"), 0o600))
	require.ErrorIs(t, fx.VacuumInto(ctx, name), ErrDestinationExists)
	require.Equal(t, map[string]string{"copy.db": "x"}, dirFiles(t, kept))
	require.NoError(t, os.Remove(at(name)))
	require.NoError(t, fx.VacuumInto(ctx, name))
	require.Empty(t, dirFiles(t, filepath.Dir(name)))
	requireCopy(t, name, "a", "b")
	ResetVFS()
	requireCopy(t, at(name), "a", "b")
}
