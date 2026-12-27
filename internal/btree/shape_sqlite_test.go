package btree

// Comparison with SQLite: the same operations build the same tree on the same
// page numbers and write the same pages. After an update of a row with an
// overflow chain only the shape of the tree is the same: any-store frees the old
// chain before it writes the new one, SQLite after it (see updateLeafCell).
//
// The other side is a rowid table, the SQLite tree that works as any-store's do:
// the entry stays on its leaf, the divider is a key, the leaf rule is the
// table-leaf one, balance_quick applies.
//
// Cells have the same size on both sides. A key has two bytes less than its
// rowid's varint, and the divider is a key and a zero byte: an interior cell is
// 4+varint(rowid) bytes there and 4+1+len(key)+1 here. A leaf cell is
// varint(P)+varint(rowid)+P there, P being the record size, and
// 1+varint(V)+len(key)+V here: equal for V = P+1.
//
// The tree is that of a table, or the one on page 1: sqlite_schema there, the
// namespaces' tree here. Some files reserve bytes at the end of each page, as the
// AES codec does.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	shapeGoldenFile = "testdata/sqlite_shapes.txt"
	shapeVersion    = "3.52.0"
)

// shapeSQLite3 is a sqlite3 shell with dbstat that reserves no bytes unless it is
// told to (Apple's reserves 12 on every page). With it the test compares with
// that SQLite in place of the golden file, and names the first difference.
func shapeSQLite3() string { return os.Getenv("ANYSTORE_SQLITE3") }

// SHAPE_SEEDS, SHAPE_EVERY and SHAPE_WRITES (operations of the runs that
// compare written pages) make a run against a live sqlite3 longer.
var shapeEnvs = []string{"SHAPE_SEEDS", "SHAPE_EVERY", "SHAPE_WRITES"}

func shapeEnv(name string, def int) int {
	if n, _ := strconv.Atoi(os.Getenv(name)); n > 0 && shapeSQLite3() != "" {
		return n
	}
	return def
}

// shapeOp puts a blob of size bytes under rowid, or deletes the row (-1).
type shapeOp struct {
	rowid int64
	size  int
}

// shapeFile is a kind of file and of tree.
type shapeFile struct {
	ps       int
	page1    bool // the tree on page 1
	reserved int  // bytes at the end of each page: none, or the AES codec's 32
}

func (f shapeFile) usable() int { return f.ps - f.reserved }

// record is the size of SQLite's record: a NULL for each column but the last,
// and a blob of n bytes.
func (f shapeFile) record(n int) int {
	nulls := 1
	if f.page1 {
		nulls = 4
	}
	return 1 + nulls + varintSize(uint64(12+2*n)) + n
}

// newSize is s or a little more: not the old size, because SQLite doesn't write
// the same row again, and not one whose record length has a shorter varint than
// the length of the value here.
func (f shapeFile) newSize(s, old int) int {
	for p := f.record(s); s == old || p == 127 || p == 16383; p = f.record(s) {
		s++
	}
	return s
}

func (f shapeFile) sql(op shapeOp) string {
	table, rowid, blob := "t", "k", "v"
	if f.page1 {
		table, rowid, blob = "sqlite_schema", "rowid", "sql"
	}
	if op.size < 0 {
		return fmt.Sprintf("DELETE FROM %s WHERE %s=%d;\n", table, rowid, op.rowid)
	}
	return fmt.Sprintf("INSERT OR REPLACE INTO %s(%s,%s) VALUES(%d,zeroblob(%d));\n", table, rowid, blob, op.rowid, op.size)
}

func (f shapeFile) apply(t testing.TB, tx *WriteTx, ns *Namespace, op shapeOp) {
	if op.size < 0 {
		require.NoError(t, tx.Delete(ns, shapeKey(op.rowid)))
		return
	}
	require.NoError(t, tx.Put(ns, shapeKey(op.rowid), make([]byte, f.record(op.size)+1)))
}

// shapeSameChain reports whether a record of p bytes keeps as much of its cell
// on the leaf on both sides. With a rowid of 9 bytes key and value have p+8.
func shapeSameChain(usable, p int) bool {
	lim := tableLeafLimits(usable)
	local := localPayloadSize(p, lim)
	return p > lim.maxLocal && local != lim.minLocal && localPayloadSize(p+8, lim) == local+8
}

// shapeKey maps a rowid whose varint has v bytes, v > 3, to a key of v-2 bytes
// in the same order: v, or 0 for a negative rowid, and the low bytes. So there
// are 256 such rowids of 4 bytes.
func shapeKey(rowid int64) []byte {
	v := varintSize(uint64(rowid))
	b := binary.BigEndian.AppendUint64(nil, uint64(rowid)-1<<(7*(v-1)))
	if b[10-v] = byte(v); rowid < 0 {
		b[10-v] = 0
	}
	return b[10-v:]
}

// Inserts only, and workloads that delete too. chain never updates a row.
var (
	shapeInserts = []string{"asc", "desc", "replay", "small"}
	shapeDeletes = []string{"drain", "mixed", "dividers", "chain"}
)

// shapeChainUpdates is mixed with the rows of chain.
const shapeChainUpdates = "chain-updates"

// shapeOps returns the first n operations of a workload. The -large ones have
// cells that take a good part of a page. See shapePlaces for runs-<places> and
// even-<places>.
func shapeOps(kind string, f shapeFile, n int, seed int64) []shapeOp {
	if kind == "full-root" {
		return shapeFullRoot(f, n, seed)
	}
	if how, places, _ := strings.Cut(kind, "-"); how == "runs" || how == "even" {
		k, _ := strconv.Atoi(places)
		return shapePlaces(how == "even", k, f, n, seed)
	}
	r, ps := rand.New(rand.NewSource(seed)), f.usable()
	kind, large := strings.CutSuffix(kind, "-large")
	maxBlob := ps - 50 // stays on the leaf on both sides
	var live []int64
	sizes := map[int64]int{}
	size := func() int {
		switch p := r.Intn(10); {
		case kind == "small":
			return r.Intn(20)
		case (kind == "chain" || kind == shapeChainUpdates) && p < 6:
			n := ps + r.Intn(3*ps)
			for !shapeSameChain(ps, f.record(n)) {
				n++
			}
			return n
		case large && p < 7, kind == "dividers" && ps >= 4096 && p < 7:
			return maxBlob/4 + r.Intn(maxBlob*3/4) // enough leaves for many dividers
		case p == 0:
			return r.Intn(maxBlob)
		case p < 4:
			return r.Intn(maxBlob/4 + 1)
		}
		return r.Intn(40)
	}
	const base, end = int64(1) << 56, int64(1)<<56 + 1<<48
	random := func() int64 {
		if kind == "dividers" { // rowids whose varints have 4 to 9 bytes
			v := 4 + r.Intn(6)
			return 1<<(7*(v-1)) + r.Int63n(1<<(8*(v-3)))
		}
		return base + r.Int63n(end-base)
	}
	var ops []shapeOp
	for i := range n {
		var id int64
		del, grow := false, i*12/5/n%2 == 0
		switch p := r.Intn(100); {
		case kind == "asc":
			id = base + int64(i)*1000
		case kind == "desc":
			id = end - int64(i+1)*1000
		case kind == "replay": // runs of 40, ascending inside, each left of the last
			id = end - int64(i/40+1)*100000 + int64(i%40)*1000
		case kind == "small", len(live) == 0:
			id = random()
		case kind == "drain", kind == "chain": // fill, then delete everything, twice
			if del = i*4/n%2 == 1; !del {
				id = random()
			}
		case grow && p < 8 || !grow && p < 60: // grow, shrink, grow, with updates
			del = true
		case grow && p < 25 || !grow && p < 80:
			id = live[r.Intn(len(live))]
		default:
			id = random()
		}
		if del {
			j := r.Intn(len(live))
			ops = append(ops, shapeOp{live[j], -1})
			delete(sizes, live[j])
			live = slices.Delete(live, j, j+1)
			continue
		}
		old, found := sizes[id]
		if !found {
			old = -1
		}
		s := f.newSize(size(), old)
		if sizes[id] = s; !found {
			live = append(live, id)
		}
		ops = append(ops, shapeOp{id, s})
	}
	return ops
}

// shapePlaces returns the first n operations of a workload with a fixed number
// of places for rows. A run fills some places next to each other, empties them,
// or flips them, while the rest of the tree stays as it is. A row of over half a
// page between two smaller ones splits their leaf in three, and flipping it does
// so again and again.
//
// An even workload fills all places from one side and then empties them evenly,
// so that all interior pages get down to a third at about the same time and
// three of them fit in one. The number of places has to be a prime for that, and
// shapePlace allows 1792.
func shapePlaces(even bool, places int, f shapeFile, n int, seed int64) (ops []shapeOp) {
	r, maxBlob := rand.New(rand.NewSource(seed)), f.usable()-50
	if f.ps > 8192 {
		maxBlob-- // the length of the blob takes a byte more in the record
	}
	sizes := slices.Repeat([]int{-1}, places) // of the rows, -1 for none
	size := func(kind int) int {
		switch kind {
		case 0: // two to a leaf
			return maxBlob/3 + r.Intn(maxBlob/6)
		case 1: // one to a leaf
			return maxBlob/2 + r.Intn(maxBlob/2)
		case 2: // a full leaf
			return maxBlob - 1 - r.Intn(8)
		}
		return r.Intn(maxBlob)
	}
	const empty, flip, fill = 0, 1, 2
	for run := 0; len(ops) < n; run++ {
		do, width, back := r.Intn(3), 1+r.Intn(places)>>r.Intn(8), r.Intn(2) == 0
		first, step, count := r.Intn(places-width+1), 1+r.Intn(width), 1+r.Intn(width+4)
		kinds, every := [2]int{r.Intn(4), r.Intn(4)}, 2 // every other row is of the first kind
		if even {
			do, width, first, step, count = fill, places, 0, 1, places
			kinds, every = [2]int{3, 1}, 2+r.Intn(10)
			if run%2 == 1 {
				do, step = empty, places*618/1000 // the golden ratio
			}
		}
		for k := range count {
			i := first + k*step%width
			if back {
				i = 2*first + width - 1 - i
			}
			s, there := -1, sizes[i] >= 0
			if do == empty && !there || do == fill && there && r.Intn(5) > 0 {
				continue
			}
			if do == fill || !there {
				s = f.newSize(size(kinds[min(i%every, 1)]), sizes[i])
			}
			sizes[i] = s
			ops = append(ops, shapeOp{shapePlace(i, places), s})
		}
	}
	return ops[:n]
}

// shapeFullRoot returns the first n operations of a workload that fills the root
// to the last byte, changes one row in the middle, and deletes all rows again.
// The leaves have one row each but for two in the middle: where the dividers of 13
// bytes of the negative rowids end and those of 8 begin. When a cut moves to the
// left there, the root gets a longer divider and has no room for it. So it can
// have three cells too many, and a delete can make the tree deeper. Not for pages
// of more than 2048 bytes: shapeKey has not enough keys with a short divider.
func shapeFullRoot(f shapeFile, n int, seed int64) (ops []shapeOp) {
	r, maxBlob := rand.New(rand.NewSource(seed)), f.usable()-50
	room := f.usable() - 12
	if f.page1 {
		room -= 100
	}
	const short = int64(1) << 21 // the first rowid of 4 bytes
	for len(ops) < n {
		var rows []int64
		put := func(rowid int64, percent, more int) { // of the largest row
			ops = append(ops, shapeOp{rowid, f.newSize((percent+r.Intn(more))*maxBlob/100, -1)})
			rows = append(rows, rowid)
		}
		// A divider and its slot take 15 bytes, or 10. Less than 5 stay free.
		left := 2*(1+r.Intn(room/30-1)) + room%10/5
		for i := range left {
			put(int64(i-left-10), 90, 10)
		}
		put(-2, 50, 10)
		put(short, 30, 10)
		put(short+2, 50, 10)
		put(short+4, 5, 10)
		for i := range (room-15*left)/10 - 1 {
			put(short+10+int64(i), 90, 10)
		}
		if i := left + r.Intn(5); i < left+4 && r.Intn(2) == 0 {
			ops = append(ops, shapeOp{rows[i], -1})
			rows = slices.Delete(rows, i, i+1)
		} else {
			put([]int64{-3, -1, short + 1, short + 3, short + 5}[r.Intn(5)], 1, 99)
		}
		for _, rowid := range rows {
			ops = append(ops, shapeOp{rowid, -1})
		}
	}
	return ops[:n]
}

// shapePlace is the rowid of place i. One seventh of the rowids is negative, one
// has varints of 4 bytes, and so on up to 9, so that dividers differ in size. The
// long dividers of the negative ones come before the shortest: a cut that moves
// left there gives the parent a longer divider than it had.
func shapePlace(i, places int) int64 {
	class := i * 7 / places
	id := int64(i - (class*places+6)/7)
	if class == 0 {
		return id - 1<<40
	}
	return id + 1<<(7*(class+2))
}

// shapeTrees returns the tree after every every operations.
func shapeTrees(t *testing.T, f shapeFile, ops []shapeOp, every int) (trees [][]string) {
	db, tx, ns := shapeDB(t, f)
	defer func() { _ = tx.Rollback() }()
	for i, op := range ops {
		f.apply(t, tx, ns, op)
		if (i+1)%every == 0 {
			trees = append(trees, treeShape(t, writerBtree(tx, ns), ns.rootPage, 1, nil))
		}
	}
	requireNoPins(t, db.pager)
	return trees
}

// shapeOnly leaves the chains and the page numbers out of the trees.
func shapeOnly(trees shapeFunc) shapeFunc {
	return func(t *testing.T, f shapeFile, ops []shapeOp, every int) [][]string {
		out := trees(t, f, ops, every)
		for i := range out {
			out[i] = slices.DeleteFunc(out[i], func(l string) bool { return strings.Contains(l, " overflow ") })
			for j, l := range out[i] {
				_, out[i][j], _ = strings.Cut(l, " ")
			}
		}
		return out
	}
}

// shapeOften puts 20 trees into each check, because what a rare balance did wrong
// can be gone some operations later.
func shapeOften(trees shapeFunc) shapeFunc {
	return func(t *testing.T, f shapeFile, ops []shapeOp, every int) (out [][]string) {
		n := 20
		if every%n != 0 {
			n = 1
		}
		for c := range slices.Chunk(trees(t, f, ops, every/n), n) {
			out = append(out, slices.Concat(c...))
		}
		return out
	}
}

// shapeNoPage1 leaves page 1 out of the written pages. When a commit takes a page
// from the freelist and gives another back, SQLite writes page 1 and any-store
// doesn't: docs/btree/NOTES.md#drift-2026-11-12-5-page-1-written-when-its-header-changes
func shapeNoPage1(writes shapeFunc) shapeFunc {
	return func(t *testing.T, f shapeFile, ops []shapeOp, every int) [][]string {
		out := writes(t, f, ops, every)
		for _, commits := range out {
			for i, pages := range commits {
				commits[i] = strings.TrimPrefix(pages[1:], "1 ")
			}
		}
		return out
	}
}

func shapeDB(t *testing.T, f shapeFile) (*DB, *WriteTx, *Namespace) {
	opts := Options{PageSize: uint32(f.ps), DisableAutoCheckpoint: true}
	if f.reserved > 0 {
		aes, err := NewAESCodec(make([]byte, 32))
		require.NoError(t, err)
		opts.Codec = aes
	}
	db := openModelDB(t, opts)
	require.Equal(t, f.usable(), db.pager.usableSize())
	ns := &Namespace{rootPage: 1}
	if !f.page1 {
		createNamespaces(t, db, "t")
		var err error
		ns, err = db.getNamespaceLocked("t")
		require.NoError(t, err)
	}
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	return db, tx, ns
}

// shapeTreesSQLite asks dbstat, which takes the content offset of an empty page of
// 65536 bytes for 0 and gives a negative number of unused bytes.
func shapeTreesSQLite(t *testing.T, f shapeFile, ops []shapeOp, every int) (trees [][]string) {
	name := "t"
	if f.page1 {
		name = "sqlite_schema"
	}
	var sql bytes.Buffer
	sql.WriteString("BEGIN;\n")
	for i, op := range ops {
		sql.WriteString(f.sql(op))
		if (i+1)%every == 0 {
			fmt.Fprintf(&sql, "SELECT '#';\nSELECT 'p'||pageno||' '||(length(path)-length(replace(path,'/','')))||' '||pagetype||' '||ncell||' '||((unused+65536)%%65536) FROM dbstat WHERE name='%s' ORDER BY path;\n", name)
		}
	}
	sql.WriteString("COMMIT;\n")
	out, _ := shapeSQLite(t, f, sql.String())
	for _, p := range strings.Split(out, "#\n")[1:] {
		trees = append(trees, strings.Split(strings.TrimSpace(p), "\n"))
	}
	return trees
}

// shapeSQLite runs the statements on a new file and returns the output and the
// WAL as it is at the end. With writable_schema on, sqlite_schema takes any row.
func shapeSQLite(t *testing.T, f shapeFile, sql string) (out string, wal []byte) {
	file := filepath.Join(t.TempDir(), "s.db")
	start := "CREATE TABLE t(k INTEGER PRIMARY KEY, v BLOB);"
	if f.page1 {
		start = ".dbconfig defensive off\nPRAGMA writable_schema=ON;"
	}
	reserve := ""
	if f.reserved > 0 {
		reserve = fmt.Sprintf(".filectrl reserve_bytes %d", f.reserved)
	}
	cmd := exec.Command(shapeSQLite3(), file)
	cmd.Stdin = strings.NewReader(fmt.Sprintf(`%s
PRAGMA page_size=%d;
PRAGMA journal_mode=WAL;
PRAGMA synchronous=OFF;
PRAGMA wal_autocheckpoint=0;
%s
%s.shell cp %s-wal %s.copy
`, reserve, f.ps, start, sql, file, file))
	b, err := cmd.CombinedOutput()
	require.NoError(t, err, string(b))
	head, err := os.ReadFile(file)
	require.NoError(t, err)
	require.EqualValues(t, f.reserved, head[20], "bytes that this sqlite3 reserves on every page")
	wal, err = os.ReadFile(file + ".copy")
	require.NoError(t, err)
	return string(b), wal
}

// shapeWrites returns the pages each operation writes, one commit for each, in
// groups of every operations.
func shapeWrites(t *testing.T, f shapeFile, ops []shapeOp, every int) [][]string {
	db, tx, ns := shapeDB(t, f)
	defer func() { _ = tx.Rollback() }()
	for _, op := range ops {
		f.apply(t, tx, ns, op)
		require.NoError(t, tx.Commit())
		var err error
		tx, err = db.BeginWrite()
		require.NoError(t, err)
	}
	wal, err := os.ReadFile(db.pager.path + "-wal")
	require.NoError(t, err)
	return walWrites(t, wal, f.ps, len(ops), every)
}

func shapeWritesSQLite(t *testing.T, f shapeFile, ops []shapeOp, every int) [][]string {
	var sql strings.Builder
	for _, op := range ops {
		sql.WriteString(f.sql(op))
	}
	_, wal := shapeSQLite(t, f, sql.String())
	return walWrites(t, wal, f.ps, len(ops), every)
}

// walWrites lists the pages of the last n commits of a WAL.
func walWrites(t *testing.T, wal []byte, ps, n, every int) [][]string {
	var commits []string
	var pages []uint32
	for off := 32; off+24+ps <= len(wal); off += 24 + ps {
		pages = append(pages, binary.BigEndian.Uint32(wal[off:]))
		if binary.BigEndian.Uint32(wal[off+4:]) != 0 {
			slices.Sort(pages)
			commits = append(commits, fmt.Sprint(pages))
			pages = pages[:0]
		}
	}
	require.GreaterOrEqual(t, len(commits), n)
	return slices.Collect(slices.Chunk(commits[len(commits)-n:], every))
}

// shapeGolden holds what SQLite gave: run -> check -> {operations, result}.
type shapeGolden struct {
	want   map[string][][2]string
	update *bytes.Buffer // ANYSTORE_SHAPE_UPDATE=1: the new file
	runs   int           // that were compared
}

func loadShapeGolden(t *testing.T) *shapeGolden {
	g := &shapeGolden{want: map[string][][2]string{}}
	if os.Getenv("ANYSTORE_SHAPE_UPDATE") == "1" {
		for _, name := range shapeEnvs {
			require.Empty(t, os.Getenv(name), "%s makes other runs than the stored ones", name)
		}
		out, err := exec.Command(shapeSQLite3(), ":memory:", "SELECT sqlite_version()").Output()
		require.NoError(t, err)
		require.Equal(t, shapeVersion, strings.TrimSpace(string(out)))
		g.update = bytes.NewBufferString("# Trees and written pages of SQLite " + shapeVersion + ". Written by\n" +
			"# ANYSTORE_SHAPE_UPDATE=1 ANYSTORE_SQLITE3=<shell with dbstat> go test -run TestBalance_MatchesSQLite\n" +
			"# run, operations so far, hash of the operations, hash of the result\n")
		return g
	}
	b, err := os.ReadFile(shapeGoldenFile)
	require.NoError(t, err)
	for l := range strings.Lines(string(b)) {
		if l[0] == '#' {
			continue
		}
		p := strings.Fields(l)
		require.Len(t, p, 4)
		g.want[p[0]] = append(g.want[p[0]], [2]string{p[2], p[3]})
	}
	return g
}

func shapeSum(lines []string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(lines, "\n"))))[:16]
}

type shapeFunc func(t *testing.T, f shapeFile, ops []shapeOp, every int) [][]string

// check compares what any-store and SQLite did, from a live sqlite3 or from
// the golden file.
func (g *shapeGolden) check(t *testing.T, name string, f shapeFile, ops []shapeOp, every int, ours, sqlite shapeFunc) {
	got := ours(t, f, ops, every)
	opsSum := make([]string, len(got)) // of the operations up to each check
	h := sha256.New()
	for i := range opsSum {
		for _, op := range ops[i*every:][:every] {
			_ = binary.Write(h, binary.BigEndian, [2]int64{op.rowid, int64(op.size)})
		}
		opsSum[i] = fmt.Sprintf("%x", h.Sum(nil)[:8])
	}
	if shapeSQLite3() == "" {
		gold := g.want[name]
		require.Len(t, gold, len(got), "%s has other checks for this run", shapeGoldenFile)
		for i, w := range gold {
			require.Equal(t, w[0], opsSum[i], "these are not the operations of %s", shapeGoldenFile)
			require.Equal(t, w[1], shapeSum(got[i]), `up to operation %d any-store no longer does what SQLite does ("tree" runs compare the pages of the tree, "writes" runs the pages of each commit).
The stored results are SQLite's, so making them again doesn't help. To see the first difference, set ANYSTORE_SQLITE3 to a sqlite3 %s built with SQLITE_ENABLE_DBSTAT_VTAB`, (i+1)*every, shapeVersion)
		}
		return
	}
	want := sqlite(t, f, ops, every)
	require.Len(t, got, len(want))
	lines := 0
	for i, w := range want {
		lines += len(w)
		if !slices.Equal(w, got[i]) {
			j := 0
			for j < min(len(w), len(got[i])) && w[j] == got[i][j] {
				j++
			}
			near := func(s []string) string { return strings.Join(s[min(max(j-3, 0), len(s)):min(j+5, len(s))], " | ") }
			t.Fatalf("up to operation %d: line %d differs\nsqlite    %s\nany-store %s", (i+1)*every, j, near(w), near(got[i]))
		}
		if g.update != nil {
			fmt.Fprintf(g.update, "%s %d %s %s\n", name, (i+1)*every, opsSum[i], shapeSum(w))
		}
	}
	g.runs++
	t.Logf("%d operations, %d checks equal, %d lines", len(ops), len(want), lines)
}

// TestBalance_MatchesSQLite compares the trees and the pages written.
func TestBalance_MatchesSQLite(t *testing.T) {
	skipInLegacyFormatSuite(t)
	g, runs := loadShapeGolden(t), 0
	run := func(what, kind string, f shapeFile, nOps, every int, ours, sqlite shapeFunc) {
		for seed := int64(1); seed <= int64(shapeEnv("SHAPE_SEEDS", 1)); seed++ {
			runs++
			name := fmt.Sprintf("%s/%s/%d/%d", what, kind, f.ps, seed)
			t.Run(name, func(t *testing.T) {
				g.check(t, name, f, shapeOps(kind, f, nOps, seed), every, ours, sqlite)
			})
		}
	}
	tree := func(what, kind string, f shapeFile, nOps int) {
		run(what, kind, f, nOps, shapeEnv("SHAPE_EVERY", nOps/30), shapeTrees, shapeTreesSQLite)
	}
	writes := func(what, kind string, f shapeFile) {
		n := shapeEnv("SHAPE_WRITES", 1500)
		run(what, kind, f, n, n/10, shapeWrites, shapeWritesSQLite)
	}
	for _, ps := range []int{512, 1024, 4096} {
		f := shapeFile{ps: ps}
		for i, kind := range slices.Concat(shapeInserts, shapeDeletes) {
			nOps := 6000
			if ps >= 4096 && i >= len(shapeInserts) && kind != "chain" {
				nOps = 30000 // a page has almost 300 children
			}
			for _, kind := range []string{kind, kind + "-large"} {
				if kind == "small-large" || kind == "chain-large" {
					continue
				}
				tree("tree", kind, f, nOps)
				if ps != 1024 {
					writes("writes", kind, f)
				}
			}
		}
		run("shape", shapeChainUpdates, f, 6000, shapeEnv("SHAPE_EVERY", 200), shapeOnly(shapeTrees), shapeOnly(shapeTreesSQLite))
	}
	for _, ps := range []int{512, 4096} {
		for _, kind := range []string{"asc", "drain", "mixed", "mixed-large"} {
			tree("tree-page1", kind, shapeFile{ps: ps, page1: true}, 6000)
			writes("writes-page1", kind, shapeFile{ps: ps, page1: true})
		}
		tree("tree-reserved", "mixed", shapeFile{ps: ps, reserved: 32}, 6000)
	}
	// Balances that the workloads above hardly ever do.
	for _, w := range []struct {
		what  string
		f     shapeFile
		kinds string
	}{
		{"trees", shapeFile{ps: 512}, "full-root runs-7 runs-541 runs-1451 even-103 even-967 even-971 even-1777"},
		{"trees-page1", shapeFile{ps: 512, page1: true}, "full-root runs-7 runs-113 runs-263 runs-379 runs-479 even-61 even-103"},
		{"trees-reserved", shapeFile{ps: 512, reserved: 32}, "full-root runs-137 runs-167 runs-283 even-211"},
		{"trees-page1", shapeFile{ps: 1024, page1: true}, "full-root runs-7 runs-229 runs-409"},
		{"trees", shapeFile{ps: 4096}, "runs-1381"},
		{"trees-page1", shapeFile{ps: 4096, page1: true}, "even-1597"},
		{"trees", shapeFile{ps: 65536}, "runs-7"},
		// Without reserved bytes SQLite cannot delete the last row below page 1:
		// editPage takes the content offset of the empty page, 65536, for 0
		// (btree.c:7894).
		{"trees-page1", shapeFile{ps: 65536, page1: true, reserved: 32}, "runs-7"},
	} {
		n := 6000
		if w.f.ps == 65536 {
			n = 1000
		}
		for _, kind := range strings.Fields(w.kinds) {
			run(w.what, kind, w.f, n, shapeEnv("SHAPE_EVERY", n/10), shapeOften(shapeTrees), shapeOften(shapeTreesSQLite))
		}
	}
	for _, w := range []struct{ what, kind string }{
		{"pages", "runs-541"}, {"pages", "even-103"}, {"pages-page1", "full-root"}, {"pages-page1", "runs-113"},
	} {
		n := shapeEnv("SHAPE_WRITES", 1500)
		run(w.what, w.kind, shapeFile{ps: 512, page1: w.what != "pages"}, n, n/10, shapeNoPage1(shapeWrites), shapeNoPage1(shapeWritesSQLite))
	}
	if g.update != nil && !t.Failed() {
		require.Equal(t, runs, g.runs, "all runs have to take part in an update")
		require.NoError(t, os.WriteFile(shapeGoldenFile, g.update.Bytes(), 0o644))
	}
}
