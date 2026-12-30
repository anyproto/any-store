//go:build (linux || darwin) && (amd64 || arm64)

package btree

// A vacuum beside other processes, and one that is killed.

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	vacuumChildPath = "TEST_VACUUM_CHILD_PATH"
	vacuumChildStep = "TEST_VACUUM_CHILD_STEP"
)

var vacuumChildOpts = Options{DisableAutoCheckpoint: true, Checksum: true, CacheSize: 20, MmapSize: 64 << 20}

// crashStep is a moment at which a process that vacuums, commits, checkpoints,
// writes on and truncates the log is killed: when it calls at with from, or in the
// hook that arm sets then. What is there afterwards is one of three states: 0
// before the vacuum, 1 after it, 2 with the rows written after that.
type crashStep struct {
	name     string
	from     string // "" for the start
	arm      func(db *DB, die func())
	copied   bool // the log was copied in full before: the vacuum starts it over
	attached int  // the state a process sees that was there all along
	later    int  // the state one finds that opens the database after it
}

func atCall(n int, die func()) func() {
	return func() {
		if n--; n == 0 {
			die()
		}
	}
}

func atRestart(step string) func(*DB, func()) {
	return func(_ *DB, die func()) {
		testRestartLogHook = func(s string) {
			if s == step {
				die()
			}
		}
	}
}

func atReset(step string) func(*DB, func()) {
	return func(_ *DB, die func()) {
		testResetWALHook = func(s string) {
			if s == step {
				die()
			}
		}
	}
}

// afterSpills is after 20 pages of the transaction are in the log. The hook is
// called for the pages of the temporary file too.
func afterSpills(db *DB, die func()) {
	testAfterSpillHook = func() {
		if db.pager.wal.nFrame.Load()-db.pager.walBaseFrame() >= 20 {
			die()
		}
	}
}

func atCommitFrame(_ *DB, die func()) {
	testCommitPublishErrHook = func() error { die(); return nil }
}

var crashSteps = []crashStep{
	// The first pages spilled are those of the temporary file.
	{"while it builds", "", func(_ *DB, die func()) { testAfterSpillHook = atCall(20, die) }, false, 0, 0},
	{"while it copies back", "", func(_ *DB, die func()) { testBackupPageFetchedHook = atCall(30, die) }, false, 0, 0},
	{"after a spill", "", afterSpills, false, 0, 0},
	{"after a spill, log over", "", afterSpills, true, 0, 0},
	{"before the log starts over", "", atRestart("restart"), true, 0, 0},
	{"before the log's header", "", atRestart("restarted"), true, 0, 0},
	{"after the log's header", "", atRestart("header-synced"), true, 0, 0},
	{"before the commit", "", func(_ *DB, die func()) { testWriterFinishHook = die }, false, 0, 0},
	// The commit frame is in the log and not in the wal-index: a recovery finds
	// it, and who was there does not. The next commit of that one overwrites it.
	{"commit frame written", "", atCommitFrame, false, 0, 1},
	{"commit frame written, log over", "", atCommitFrame, true, 0, 1},
	{"commit published", "", func(_ *DB, die func()) { testCommitPostPublishHook = die }, false, 1, 1},
	{"committed", "the commit", nil, false, 1, 1},
	{"before the checkpoint copies", "the commit", func(_ *DB, die func()) { testCheckpointRead0Hook = die }, false, 1, 1},
	{"file truncated", "the commit", func(db *DB, die func()) {
		db.pager.wal.onTruncate = func(int64) { die() }
	}, false, 1, 1},
	{"checkpointed", "the checkpoint", nil, false, 1, 1},
	{"before the next log's header", "the checkpoint", atRestart("restarted"), false, 1, 1},
	{"after the next log's header", "the checkpoint", atRestart("header-synced"), false, 1, 1},
	{"the next log's commit frame", "the checkpoint", atRestart("publish"), false, 1, 2},
	{"before the log's reset", "the next commit", atReset("publish"), false, 2, 2},
	{"log reset, not truncated", "the next commit", atReset("truncate"), false, 2, 2},
	{"log truncated", "the next commit", atReset("truncated"), false, 2, 2},
}

// vacuumChild is what the killed process does. at is called after each part.
func vacuumChild(t *testing.T, db *DB, at func(part string)) {
	at("")
	vacuum(t, db)
	at("the commit")
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	at("the checkpoint")
	putRows(t, db, "a", lastRows(60, 3000)...)
	at("the next commit")
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
}

// killVacuumChild runs TestVacuumCrash_Killed again as a child process that is
// killed at a step, and has its temporary files in a directory of its own.
func killVacuumChild(t *testing.T, path, step string) {
	t.Helper()
	temps := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestVacuumCrash_Killed$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), vacuumChildPath+"="+path, vacuumChildStep+"="+step, "TMPDIR="+temps)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "step %q was not reached: %s", step, out)
	status := exit.Sys().(syscall.WaitStatus)
	require.True(t, status.Signaled() && status.Signal() == syscall.SIGKILL, "step %q: %s", step, out)
	require.Empty(t, fileNames(t, temps))
}

// A process is killed at every step of a vacuum and of what follows it. The
// database is the old one or the new one, for a process that was there with a
// reader open as for one that comes later; both write on, and no temporary file is
// left.
func TestVacuumCrash_Killed(t *testing.T) {
	if path := os.Getenv(vacuumChildPath); path != "" {
		db, err := Open(path, vacuumChildOpts)
		require.NoError(t, err)
		die := func() {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
		i := slices.IndexFunc(crashSteps, func(s crashStep) bool { return s.name == os.Getenv(vacuumChildStep) })
		step := crashSteps[i]
		vacuumChild(t, db, func(part string) {
			if part != step.from {
				return
			}
			if step.arm == nil {
				die()
			}
			step.arm(db, die)
		})
		return
	}
	seed, start := holedFile(t, vacuumChildOpts, 600)
	require.NoError(t, seed.Close())
	rows := lastRows(120, 3000) // the child writes the first 60
	prepare := func(t *testing.T, copied bool) *DB {
		path := filepath.Join(t.TempDir(), "main.db")
		copyFile(t, seed.Path(), path)
		db, err := testOpen(t, path, vacuumChildOpts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		putRows(t, db, "a", rows[60:80]...)
		if copied {
			require.NoError(t, db.Checkpoint(CheckpointPassive))
		}
		return db
	}
	start = start.with("a", rows[60:80]...)
	contents := []content{start, start, start.with("a", rows[:60]...)}
	ref := prepare(t, false)
	states := []version{versionOf(t, ref)}
	vacuumChild(t, ref, func(step string) {
		if step == "the commit" || step == "the next commit" {
			states = append(states, versionOf(t, ref))
		}
	})
	require.Len(t, states, 3)

	for i, step := range crashSteps {
		// A checkpoint copies nothing with a reader there.
		reader := step.from == ""
		for _, attached := range []bool{true, false} {
			if testing.Short() && attached == (i%2 == 0) {
				continue
			}
			t.Run(fmt.Sprintf("%s, attached %v", step.name, attached), func(t *testing.T) {
				db := prepare(t, step.copied)
				require.Equal(t, states[0], versionOf(t, db))
				var old *ReadTx
				if attached && reader {
					old = beginRead(t, db)
					require.Equal(t, step.copied, old.walSlot == 0)
				}
				killVacuumChild(t, db.Path(), step.name)
				found := step.attached
				if !attached {
					path := db.Path()
					rawClose(db)
					found = step.later
					var err error
					db, err = testOpen(t, path, vacuumChildOpts)
					require.NoError(t, err)
					defer func() { require.NoError(t, db.Close()) }()
				}
				require.Equal(t, states[found], versionOf(t, db))
				requireNow(t, db, contents[found])
				putRows(t, db, "a", rows[80:]...)
				want := contents[found].with("a", rows[80:]...)
				requireNow(t, db, want)
				requireReopened(t, db, vacuumChildOpts, want)
				if old != nil {
					requireContent(t, old, start)
					require.NoError(t, old.Rollback())
				}
				vacuum(t, db)
				require.NoError(t, db.Checkpoint(CheckpointTruncate))
				requireNow(t, db, want)
				requireReopened(t, db, vacuumChildOpts, want)
				require.Equal(t, int64(versionOf(t, db).size)*4096, fileSize(t, db.Path()))
			})
		}
	}
}

// A vacuum is committed, and the process and the shared memory are gone: recovery
// reads the new database and its size from the log, and a checkpoint cuts the
// file.
func TestVacuum_RecoveredLog(t *testing.T) {
	tempFilesIn(t)
	opts := vacuumChildOpts
	db, want := holedFile(t, opts, 600)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	full := fileSize(t, db.Path())
	vacuum(t, db)
	done := versionOf(t, db)
	again, end := reopened(t, db, opts)
	defer end()
	require.Equal(t, full, fileSize(t, again.Path()))
	require.Equal(t, done, versionOf(t, again))
	requireNow(t, again, want)
	require.NoError(t, again.Checkpoint(CheckpointPassive))
	require.Equal(t, int64(done.size)*4096, fileSize(t, again.Path()))
	requireNow(t, again, want)
}

// vacuumPeer is one of two processes that work on a database, told what to do by
// a line of text.
type vacuumPeer struct {
	db   *DB
	held *ReadTx
}

func (p *vacuumPeer) do(t *testing.T, line string) string {
	cmd, arg, _ := strings.Cut(line, " ")
	switch cmd {
	case "read": // the state a new reader sees
		st, err := stateOfDB(p.db)
		require.NoError(t, err)
		return fmt.Sprintf("%+v", st)
	case "hold":
		p.held = beginRead(t, p.db)
	case "held":
		st, err := stateOf(p.held)
		require.NoError(t, err)
		return fmt.Sprintf("%+v", st)
	case "release":
		require.NoError(t, p.held.Rollback())
	case "put", "delete": // rows from the n-th on
		n, err := strconv.Atoi(arg)
		require.NoError(t, err)
		rows := lastRows(n+150, 3000)[n:]
		if cmd == "put" {
			putRows(t, p.db, "a", rows...)
			break
		}
		tx := beginWrite(t, p.db)
		ns, err := tx.GetNamespace("a")
		require.NoError(t, err)
		for _, r := range rows {
			require.NoError(t, tx.Delete(ns, r.key))
		}
		require.NoError(t, tx.Commit())
	case "vacuum":
		vacuum(t, p.db)
	case "checkpoint":
		require.NoError(t, p.db.Checkpoint(CheckpointPassive))
	case "map": // the whole file; returns the usable size
		m := p.db.pager.dbMmap
		require.NoError(t, m.remap(fileSize(t, p.db.Path())))
		return strconv.Itoa(len(m.region))
	default:
		require.FailNow(t, "unknown command", line)
	}
	return "done"
}

// startVacuumPeer runs TestVacuum_PeerProcess as a child process that has the
// database open and does what it is told.
func startVacuumPeer(t *testing.T, path string) (tell func(line string) string, end func()) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestVacuum_PeerProcess$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), vacuumChildPath+"="+path)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	lines := bufio.NewScanner(stdout)
	tell = func(line string) string {
		t.Helper()
		_, err := fmt.Fprintln(stdin, line)
		require.NoError(t, err)
		var out []string
		for lines.Scan() {
			if answer, ok := strings.CutPrefix(lines.Text(), "> "); ok {
				return answer
			}
			out = append(out, lines.Text())
		}
		require.FailNow(t, "the peer has ended", "%s: %s", line, strings.Join(out, "\n"))
		return ""
	}
	return tell, func() {
		t.Helper()
		require.NoError(t, stdin.Close())
		require.NoError(t, cmd.Wait())
	}
}

// Two processes read, write, vacuum and checkpoint in turn, each with a mapping of
// the file as large as it was at its largest. Each sees at once what the other has
// committed, and a reader what it began on; the file is not cut under a reader of
// the other process.
func TestVacuum_PeerProcess(t *testing.T) {
	if path := os.Getenv(vacuumChildPath); path != "" {
		db, err := Open(path, vacuumChildOpts)
		require.NoError(t, err)
		peer := &vacuumPeer{db: db}
		for lines := bufio.NewScanner(os.Stdin); lines.Scan(); {
			fmt.Printf("> %s\n", peer.do(t, lines.Text()))
		}
		require.NoError(t, db.Close())
		return
	}
	tempFilesIn(t)
	db, _ := holedFile(t, vacuumChildOpts, 600)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	here := &vacuumPeer{db: db}

	there, end := startVacuumPeer(t, db.Path())
	pages := func() int64 { return fileSize(t, db.Path()) / 4096 }
	for turn, side := range [][2]func(string) string{
		{func(line string) string { return here.do(t, line) }, there},
		{there, func(line string) string { return here.do(t, line) }},
	} {
		a, b := side[0], side[1]
		both := func() string {
			t.Helper()
			seen := a("read")
			require.Equal(t, seen, b("read"))
			return seen
		}
		before := both()
		full := pages()
		for _, peer := range side {
			require.Equal(t, strconv.FormatInt(full*4096, 10), peer("map"))
		}
		b("hold")
		a("vacuum")
		require.Equal(t, before, b("held"))
		after := both()
		require.NotEqual(t, before, after)
		a("checkpoint")
		require.Equal(t, full, pages(), "the file is cut under a reader")
		require.Equal(t, before, b("held"))
		require.Equal(t, after, both())
		b("release")
		a("checkpoint")
		small := pages()
		require.Less(t, small+100, full)
		require.Equal(t, after, both())

		// the file grows and shrinks again under both mappings
		for i := range 4 {
			from := strconv.Itoa(1000 * turn)
			b("put " + from)
			grown := both()
			a("checkpoint")
			require.Greater(t, pages(), small+100)
			require.Equal(t, grown, both())
			b("delete " + from)
			side[i%2]("vacuum")
			shrunk := both()
			side[i/2]("checkpoint")
			require.Equal(t, small, pages())
			require.Equal(t, shrunk, both())
		}
		// for the other turn
		a("put 5000")
		a("checkpoint")
		a("delete 5000")
	}
	end()
	st, err := stateOfDB(db)
	require.NoError(t, err)
	require.NotZero(t, st)
}

// Another process rewrites the log, grows, shrinks and vacuums the database while
// this one copies it: the output is the snapshot, and the file is not cut under
// the copy.
func TestVacuumInto_PeerWrites(t *testing.T) {
	tempFilesIn(t)
	opts := vacuumChildOpts
	db, want := holedFile(t, opts, 4500)
	require.NoError(t, db.Checkpoint(CheckpointPassive)) // the next write starts the log over
	full, cookie := fileSize(t, db.Path()), versionOf(t, db).cookie
	there, end := startVacuumPeer(t, db.Path())
	there("read") // it has opened the database
	path := filepath.Join(t.TempDir(), "out.db")
	lines := []string{"put 0", "vacuum", "checkpoint", "delete 0", "checkpoint"}
	n := 0
	tx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, vacuumInto(tx, path, nil, func(int) error {
		if n < len(lines) {
			there(lines[n])
			n++
			require.GreaterOrEqual(t, fileSize(t, db.Path()), full)
		}
		return nil
	}))
	require.Equal(t, len(lines), n)
	require.Equal(t, cookie+1, requireOutput(t, db, path, want).SchemaCookie)
	require.Greater(t, versionOf(t, db).cookie, cookie)
	require.NoError(t, tx.Rollback())
	there("checkpoint")
	require.Less(t, fileSize(t, db.Path()), full)
	end()
}

// intoChild is the environment variable with the path of the database that the
// child process of TestVacuumInto_Killed copies.
const intoChild = "ANYSTORE_TEST_INTO_CHILD"

// The process is killed at a point of a VacuumInto. Before the commit nothing at the
// path is a database, whatever the file has: the next call and the next open take
// it. After it, the file is the copy. The database that is copied is as it was.
func TestVacuumInto_Killed(t *testing.T) {
	opts := vacuumChildOpts
	opts.CacheSize = 20
	if path := os.Getenv(intoChild); path != "" {
		db, err := Open(path, opts)
		require.NoError(t, err)
		die := func() {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
		step := os.Getenv(vacuumChildStep)
		testOpenStageHook = func(p *pager, stage string) {
			if stage == step {
				die()
			}
		}
		tx, err := db.BeginRead()
		require.NoError(t, err)
		require.NoError(t, vacuumInto(tx, os.Getenv(vacuumChildPath), nil, func(n int) error {
			if fmt.Sprint("look ", n) == step {
				die()
			}
			return nil
		}))
		return
	}
	db, want := holedFile(t, opts, 2500)
	path, state := db.Path(), versionOf(t, db)
	require.NoError(t, db.Close())
	for _, step := range []string{"journal-opened", "look 1", "look 2", "look 3", "filled", "journal-deleted"} {
		for _, next := range []string{"a copy", "an open", "an in-process open"} {
			t.Run(step+", then "+next, func(t *testing.T) {
				dir := t.TempDir()
				out := filepath.Join(dir, "out.db")
				cmd := exec.Command(os.Args[0], "-test.run=^TestVacuumInto_Killed$", "-test.timeout=60s")
				cmd.Env = append(os.Environ(), intoChild+"="+path, vacuumChildPath+"="+out, vacuumChildStep+"="+step)
				output, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "step %q was not reached: %s", step, output)
				require.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal(), "%s", output)
				if step == "look 3" || step == "filled" {
					require.NotZero(t, fileSize(t, out))
				}
				committed := step == "journal-deleted"
				free, err := wouldCreate(out)
				require.NoError(t, err)
				require.Equal(t, !committed, free)

				db, err := testOpen(t, path, opts)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				require.Equal(t, state, versionOf(t, db))
				outOpts := db.BackupDestinationOptions()
				if next == "a copy" {
					err = vacuumInto(beginRead(t, db), out, nil, nil)
					if committed {
						require.Equal(t, ErrDatabaseExists, err)
					} else {
						require.NoError(t, err)
					}
					requireOutput(t, db, out, want)
					return
				}
				outOpts.InProcess = next == "an in-process open"
				opened, err := testOpen(t, out, outOpts)
				require.NoError(t, err)
				if committed {
					requireNow(t, opened, want)
				} else {
					requireNow(t, opened, content{})
				}
				createNS(t, opened, "new")
				require.NoError(t, opened.IntegrityCheck())
				require.NoError(t, opened.Close())
			})
		}
	}
}
