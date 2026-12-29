package anystore

import (
	"context"
	"errors"
	"fmt"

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

// beforeVacuum is what Vacuum looks at before it creates anything:
// the root of the catalog, and the record it changes.
func (db *db) beforeVacuum(tx *btree.ReadTx) (*btree.VacuumRecord, error) {
	if err := checkSystemRoot(tx); err != nil {
		return nil, err
	}
	return db.settledRecord(tx)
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
