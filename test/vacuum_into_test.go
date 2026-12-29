package test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// The copy has the documents, the indexes of every kind and the planner's
// statistics of the source, whatever kind of database that is. It opens with the
// same configuration, has no free pages and not more pages than a backup, and is
// a database of its own from then on.
func TestVacuumInto_CopyEqualsSource(t *testing.T) {
	encryptions := map[string]anystore.EncryptionConfig{
		"not encrypted": {},
		"passphrase":    {Passphrase: []byte("a passphrase"), KDFIterations: 1000},
		"key":           {Key: bytes.Repeat([]byte{7}, 32)},
	}
	legacy := os.Getenv("ANYSTORE_TEST_LEGACY_FORMAT") == "1"
	defer btree.SetCreateLegacyFormatForTest(legacy)
	for _, tt := range []struct {
		name, encryption string
		format           int
		inMemory         bool
	}{
		{"format 6", "not encrypted", 6, false},
		{"format 5", "not encrypted", 5, false},
		{"format 6, passphrase", "passphrase", 6, false},
		{"format 5, key", "key", 5, false},
		{"in memory", "not encrypted", 6, true},
		{"in memory, key", "key", 6, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			btree.SetCreateLegacyFormatForTest(tt.format == 5)
			defer btree.SetCreateLegacyFormatForTest(legacy)
			conf := func(inMemory bool) *anystore.Config {
				return &anystore.Config{Encryption: encryptions[tt.encryption], InMemory: inMemory}
			}
			fx := newFixture(t, conf(tt.inMemory))
			pad := vacuumColl(t, fx, "pad", 60)
			c := vacuumColl(t, fx, "docs", 90)
			putVersion(ctx, t, c, 40, 1)
			_, err := c.Find(`{"id":{"$gte":60}}`).Delete(ctx)
			require.NoError(t, err)
			other, err := fx.CreateCollection(ctx, "other", anystore.CollectionOptions{PrimaryKey: "u"})
			require.NoError(t, err)
			require.NoError(t, other.Insert(ctx, vacuumDoc(1, 1)))
			require.NoError(t, pad.Drop(ctx))
			look, statistics := vacuumLook(ctx, t, c), vacuumStatistics(t, vacuumSide{fixture: fx, c: c})

			dir := t.TempDir()
			require.NoError(t, fx.VacuumInto(ctx, filepath.Join(dir, "any-store-test.db")))
			copied := newFixturePath(t, dir, conf(false))
			format, err := anystore.SchemaFormat(copied.DB)
			require.NoError(t, err)
			require.Equal(t, tt.format, format)
			of, err := copied.OpenCollection(ctx, "docs")
			require.NoError(t, err)
			require.Equal(t, look, vacuumLook(ctx, t, of))
			require.Equal(t, statistics, vacuumStatistics(t, vacuumSide{fixture: copied, c: of}))
			names, err := copied.GetCollectionNames(ctx)
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"docs", "other"}, names)
			other, err = copied.OpenCollection(ctx, "other")
			require.NoError(t, err)
			_, err = other.FindId(ctx, "u1-1")
			require.NoError(t, err)

			require.NoError(t, copied.IntegrityCheck(ctx))
			report, err := copied.VerifyIntegrity(ctx)
			require.NoError(t, err)
			require.Empty(t, report.Errors)
			stats, err := copied.Stats(ctx)
			require.NoError(t, err)
			require.Zero(t, stats.FreePageCount)
			require.Equal(t, stats.PageCount*stats.PageSize, stats.TotalSizeBytes, "the pages are in the file")
			dir = t.TempDir()
			require.NoError(t, fx.Backup(ctx, filepath.Join(dir, "any-store-test.db")))
			backup, err := newFixturePath(t, dir, conf(false)).Stats(ctx)
			require.NoError(t, err)
			require.Less(t, stats.PageCount, backup.PageCount)

			putVersion(ctx, t, of, 60, 2)
			require.NoError(t, copied.Vacuum(ctx))
			require.NoError(t, copied.IntegrityCheck(ctx))
			require.Equal(t, look, vacuumLook(ctx, t, c))
			putVersion(ctx, t, c, 60, 2)
			require.Equal(t, vacuumLook(ctx, t, c), vacuumLook(ctx, t, of))
		})
	}
}

// onceThereCtx calls do when it is asked whether it has ended and the journal of
// the file is there: VacuumInto has its snapshot by then, and copies.
type onceThereCtx struct {
	context.Context
	path string
	do   func()
}

func (c *onceThereCtx) Err() error {
	if fi, err := os.Stat(c.path + "-journal"); err == nil && fi.Size() > 0 && c.do != nil {
		do := c.do
		c.do = nil
		do()
	}
	return c.Context.Err()
}

// requireIntoSnapshot copies fx, a database with the collection docs of
// vacuumColl, and has meanwhile run while it does: the copy is what was there
// before.
func requireIntoSnapshot(t *testing.T, fx *fixture, c anystore.Collection, meanwhile func()) {
	t.Helper()
	look := vacuumLook(ctx, t, c)
	dir := t.TempDir()
	while := &onceThereCtx{Context: ctx, path: filepath.Join(dir, "any-store-test.db"), do: meanwhile}
	require.NoError(t, fx.VacuumInto(while, while.path))
	require.Nil(t, while.do, "it was not asked")
	copied := newFixturePath(t, dir)
	names, err := copied.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"docs"}, names)
	of, err := copied.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	require.Equal(t, look, vacuumLook(ctx, t, of))
	require.NoError(t, copied.IntegrityCheck(ctx))
}

// changeAll changes everything a snapshot could show of the collection docs: the
// rows, the indexes, the roots and the names.
func changeAll(t testing.TB, db anystore.DB) {
	t.Helper()
	c, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	n, err := c.Count(ctx)
	require.NoError(t, err)
	putVersion(ctx, t, c, n+100, 1)
	require.NoError(t, c.DropIndex(ctx, "a"))
	require.NoError(t, c.Rename(ctx, "renamed"))
	vacuumColl(t, db, "new", 20)
	require.NoError(t, db.Vacuum(ctx))
	_, err = c.Find(`{"id":{"$lt":50}}`).Delete(ctx)
	require.NoError(t, err)
	require.NoError(t, db.Vacuum(ctx))
	// a checkpoint does not pass the snapshot, and the copy does not see it
	require.NoError(t, db.Flush(ctx, 0, anystore.FlushModeCheckpointPassive))
}

// The copy is one snapshot. The writers of this process go on beside it.
func TestVacuumInto_WritersGoOn(t *testing.T) {
	fx := newFixture(t)
	c := vacuumColl(t, fx, "docs", 100)
	// the first write starts the log over
	require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointPassive))
	requireIntoSnapshot(t, fx, c, func() { changeAll(t, fx) })
	names, err := fx.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"renamed", "new"}, names)
	require.NoError(t, fx.IntegrityCheck(ctx))
}
