package btree

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBalance_CutDividersModel: a tree whose long dividers are cut takes any change, not
// only new keys at its end, and is searched as one with whole keys.
func TestBalance_CutDividersModel(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, kind := range modelKinds {
			for _, ps := range []uint32{512, 4096} {
				t.Run(fmt.Sprintf("legacy=%v/%d/%s", legacy, ps, kind), func(t *testing.T) {
					if legacy {
						useLegacyFormat(t)
					} else {
						useCurrentFormat(t)
					}
					db := openModelDB(t, Options{PageSize: ps})
					m := newModel(t, db, kind, 1)
					for i := range 60 {
						tx, err := db.BeginWrite()
						require.NoError(t, err)
						defer func() { _ = tx.Rollback() }()
						bt := writerBtree(tx, m.ns)
						bt.cutDividers = true
						for range 1 + m.r.Intn(20) {
							if len(m.keys) > 0 && m.r.Intn(3+i/20) > 1 {
								k := []byte(m.keys[m.r.Intn(len(m.keys))])
								require.NoError(t, bt.Delete(k))
								m.unset(k)
								continue
							}
							k := modelKey(m.r, kind, m.u)
							v := modelValue(m.r, len(k), m.u, m.lim)
							require.NoError(t, bt.Put(k, v))
							m.set(k, v)
						}
						requireNoPins(t, db.pager)
						require.NoError(t, tx.Commit())
						require.NoError(t, db.IntegrityCheck(), "transaction %d", i)
					}
					rtx := beginRead(t, db)
					requireModel(t, rtx, m.ns, m.ref)
				})
			}
		}
	}
}
