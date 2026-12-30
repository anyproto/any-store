package anystore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// Vacuum is described at DB.Vacuum.
//
// The commit is not announced as a change of this process (observeCookie): to
// this process it is what the vacuum of another one is. The next transaction
// starts a schema generation, and each handle takes the roots its snapshot has
// at its next use (collection.resolve). So no handle, and no index object, is
// touched here, and there is nothing to take back when the vacuum fails.
func (db *db) Vacuum(ctx context.Context) error {
	// ~ vacuum.c:169-172 (sqlite3RunVacuum): "cannot VACUUM from within a
	// transaction".
	if ctx.Value(ctxKeyTx) != nil {
		return ErrTxInContext
	}
	return busyErr(versionErr(db.doWriteTxModified(ctx, func(tx *btree.WriteTx) (bool, error) {
		rec, err := db.beforeVacuum(&tx.ReadTx)
		if err != nil {
			return false, err
		}
		return true, tx.Vacuum(ctx, rec)
	})))
}

// VacuumInto is described at DB.VacuumInto.
func (db *db) VacuumInto(ctx context.Context, path string) error {
	if ctx.Value(ctxKeyTx) != nil { // as Vacuum
		return ErrTxInContext
	}
	open, err := db.btreeDB.OpenFiles()
	if err != nil { // closed, which is said before anything about path
		return err
	}
	if path == "" {
		return errors.New("any-store: vacuum into: no path")
	}
	// One name from here on: the working directory can change while the call waits.
	if path, err = btree.FullPathname(path); err != nil {
		return fmt.Errorf("any-store: vacuum into: %w", err)
	}
	// Before the transaction, whose begin can wait and write to the wal-index: a
	// refusal needs none.
	if err = outsideDatabases(open, path); err != nil {
		return err
	}
	rtx, err := db.ReadTx(ctx)
	if err != nil {
		return busyErr(versionErr(err))
	}
	defer func() { _ = rtx.Commit() }()
	tx := rtx.(readTx).btreeReadTx()
	rec, err := db.beforeVacuum(tx)
	if err == nil {
		err = tx.VacuumInto(ctx, path, rec)
	}
	// Somebody else's file, or this one was, and has been removed or renamed. That one
	// error says so: ErrDatabaseMoved would tell the caller to make the call again.
	if errors.Is(err, btree.ErrDatabaseExists) || errors.Is(err, btree.ErrDatabaseMoved) {
		return fmt.Errorf("%w: %s: %v", ErrDestinationExists, path, err)
	}
	if err != nil {
		return fmt.Errorf("any-store: vacuum into %s: %w", path, busyErr(versionErr(err)))
	}
	return nil
}

// beforeVacuum is what Vacuum and VacuumInto look at before they create anything:
// the root of the catalog, and the record they change.
func (db *db) beforeVacuum(tx *btree.ReadTx) (*btree.VacuumRecord, error) {
	if err := checkSystemRoot(tx); err != nil {
		return nil, err
	}
	return db.settledRecord(tx)
}

// outsideDatabases refuses path when it is the name of a file that a database keeps
// beside its own and there is something at that database's name, as in destinationFree,
// or when the database to copy is at one of path's names (databaseFiles). As no suffix
// ends another, two databases share a file in no other way. Not refused is another
// database under a name of path, such as path+"-wal": it is discarded, as
// DB.VacuumInto says. The database to copy, its log and the log's index are known by
// their identity, whatever they are called now: an empty log would pass for a file to
// write the copy into. The name the database was opened by (open.Path) counts without a
// file too. One in memory has no files and no name. A link is refused first: the looks
// at path follow it, and fail where it cannot be followed.
func outsideDatabases(open btree.OpenFiles, path string) error {
	if info, err := os.Lstat(path); err == nil && info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a link", ErrDestinationExists, path)
	}
	bases := sidecarBases(path)
	for _, base := range bases {
		if info, err := lookAt(os.Lstat, base); err != nil {
			return fmt.Errorf("any-store: vacuum into %s: %w", path, err)
		} else if info != nil {
			return fmt.Errorf("%w: %s is a name the database %s keeps beside it", ErrDestinationExists, path, base)
		}
	}
	if open.Path == "" {
		return nil
	}
	files := []os.FileInfo{open.DB, open.WAL, open.SHM}
	for _, name := range append(databaseFiles(path), bases...) {
		info, err := lookAt(osStat, name)
		own := slices.ContainsFunc(files, func(file os.FileInfo) bool { return os.SameFile(info, file) })
		if err == nil && !own {
			own, err = isSourceName(name, open)
		}
		if err != nil {
			return fmt.Errorf("any-store: vacuum into %s: %w", path, err)
		}
		if own {
			return fmt.Errorf("%w: %s: a database there would share a file with the one to copy, %s", ErrDestinationExists, path, open.Path)
		}
	}
	return nil
}

// isSourceName reports whether name is the one the source was opened by: the same name,
// in the same folder. Another case is the same name too, unless the source's file is
// there, as it was not found under name then. A look at the source's name or its folder
// that fails says nothing.
func isSourceName(name string, open btree.OpenFiles) (bool, error) {
	dirA, baseA := filepath.Split(name)
	dirB, baseB := filepath.Split(open.Path)
	if !strings.EqualFold(baseA, baseB) {
		return false, nil
	}
	if baseA != baseB {
		if info, _ := osStat(open.Path); os.SameFile(info, open.DB) {
			return false, nil
		}
	}
	// Not filepath.Dir, which would take "link/.." for the folder of link. The "." is for
	// a bare name (js/wasm), which has no folder in it.
	a, err := lookAt(osStat, dirA+".")
	b, _ := osStat(dirB + ".")
	if a != nil && b != nil {
		return os.SameFile(a, b), nil
	}
	return filepath.Clean(dirA) == filepath.Clean(dirB), err
}

// lookAt is stat for a name of a vacuum's path. It returns nil without an error where
// there is nothing, and where the system has no stat (js/wasm in a browser): the names
// decide there.
func lookAt(stat func(string) (os.FileInfo, error), name string) (os.FileInfo, error) {
	info, err := stat(name)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errors.ErrUnsupported) {
		return nil, nil
	}
	return info, err
}

// systemRoot is the root page of the system namespace: the first tree a database
// gets (db.init). A vacuum makes the trees in the order of their roots, so it is
// the one tree that stays where it is, and an open handle, of any process, can
// keep its root (db.systemNS).
const systemRoot = 2

// checkSystemRoot refuses a database whose system namespace has another root,
// which only damage leaves: a vacuum would move it under the open handles.
func checkSystemRoot(tx *btree.ReadTx) error {
	ns, err := tx.GetNamespace(systemNamespace)
	if err == nil && ns.RootPage() == systemRoot {
		return nil
	}
	if err == nil || errors.Is(err, btree.ErrNamespaceNotFound) {
		return fmt.Errorf("%w: page %d is not the root of the catalog", ErrCorrupt, systemRoot)
	}
	return err
}
