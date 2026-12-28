package btree

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

// A cursor left open as its write transaction ends keeps no page: it is
// ended, and the next transaction writes to the pages it stood on.
func TestCursor_LeftOpenAtTransactionEnd(t *testing.T) {
	key := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	for _, end := range []struct {
		name string
		do   func(*WriteTx, *Namespace) error
	}{
		{"commit", func(tx *WriteTx, ns *Namespace) error {
			if err := tx.Put(ns, key(1), nil); err != nil {
				return err
			}
			return tx.Commit()
		}},
		{"empty commit", func(tx *WriteTx, _ *Namespace) error { return tx.Commit() }},
		{"rollback", func(tx *WriteTx, _ *Namespace) error { return tx.Rollback() }},
	} {
		t.Run(end.name, func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t")
			putN(t, db, "t", 600, 20)
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			var cur [3]*Cursor
			for i := range cur {
				cur[i] = tx.NewCursor(ns)
			}
			require.NoError(t, cur[0].First())
			require.NoError(t, cur[1].Last())
			require.NoError(t, cur[2].Seek(key(300)))

			// when
			require.NoError(t, end.do(tx, ns))

			// then
			requireNoPins(t, db.pager)
			for _, c := range cur {
				require.ErrorIs(t, c.Next(), ErrTxClosed)
				require.False(t, c.Valid())
			}
			tx, err = db.BeginWrite()
			require.NoError(t, err)
			for i := range 600 {
				require.NoError(t, tx.Put(ns, append(key(i), 0), make([]byte, 60)))
			}
			for _, c := range cur {
				c.Close()
			}
			require.NoError(t, tx.Commit())
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// A cursor that is off the writer's list takes no page and says that it is
// over: one used after its Close, or made or used after its transaction ended.
func TestCursor_OffTheListTakesNoPage(t *testing.T) {
	key := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	calls := []struct {
		name string
		do   func(*Cursor) error
	}{
		{"First", (*Cursor).First},
		{"Last", (*Cursor).Last},
		{"Seek", func(c *Cursor) error { return c.Seek(key(300)) }},
		{"SeekNear", func(c *Cursor) error { return c.SeekNear(key(300)) }},
		{"SeekExact", func(c *Cursor) error { return c.SeekExact(key(300)) }},
		{"AppendValueByKey", func(c *Cursor) error { _, err := c.AppendValueByKey(key(300), nil); return err }},
		{"Next", (*Cursor).Next},
		{"Previous", (*Cursor).Previous},
		{"Skip", func(c *Cursor) error { return c.Skip(1) }},
		{"SkipBackward", func(c *Cursor) error { return c.SkipBackward(1) }},
		{"Skip 0", func(c *Cursor) error { return c.Skip(0) }},
		{"SkipBackward 0", func(c *Cursor) error { return c.SkipBackward(0) }},
		{"CountUntil", func(c *Cursor) error { _, err := c.CountUntil(key(300), true); return err }},
		{"RangeFraction", func(c *Cursor) error { _, err := c.RangeFraction(key(1), key(300)); return err }},
		{"RangeFraction of all", func(c *Cursor) error { _, err := c.RangeFraction(nil, nil); return err }},
	}
	for _, how := range []string{"closed", "transaction ended", "made after the end"} {
		t.Run(how, func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t")
			putN(t, db, "t", 600, 20)
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			c := tx.NewCursor(ns)
			switch how {
			case "closed":
				c.Close()
			case "transaction ended":
				require.NoError(t, tx.Commit())
			case "made after the end":
				c.Close()
				require.NoError(t, tx.Commit())
				c = tx.NewCursor(ns)
			}
			if how != "closed" {
				tx, err = db.BeginWrite()
				require.NoError(t, err)
			}

			// when, then
			for _, call := range calls {
				require.ErrorIs(t, call.do(c), ErrTxClosed, call.name)
				require.False(t, c.Valid(), call.name)
				requireNoPins(t, db.pager)
			}
			c.Close()
			for i := range 600 {
				require.NoError(t, tx.Put(ns, append(key(i), 0), make([]byte, 60)))
			}
			require.NoError(t, tx.Commit())
			require.NoError(t, db.IntegrityCheck())
		})
	}
}
