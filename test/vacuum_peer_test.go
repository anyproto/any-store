//go:build (linux || darwin) && (amd64 || arm64)

package test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
)

const (
	vacuumPeerDB    = "ANYSTORE_TEST_VACUUM_PEER_DB"
	vacuumPeerModel = "ANYSTORE_TEST_VACUUM_PEER_MODEL"
)

// Two processes with open handles on all kinds of indexes vacuum one database,
// and both read, write and change the schema meanwhile.
func TestVacuum_Peers(t *testing.T) {
	const rounds = 60
	if path := os.Getenv(vacuumPeerDB); path != "" {
		fx := newFixturePath(t, path)
		defer func() { fx.tmpDir = "" }() // the parent's
		model, err := json.Marshal(vacuumLoad(t, fx, 1, rounds, true))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(os.Getenv(vacuumPeerModel), model, 0o600))
		return
	}
	skipIfInMemory(t, "two processes")
	dir := t.TempDir()
	fx := newFixturePath(t, dir)
	vacuumColl(t, fx, "docs", documentsOfAWriter)
	peerModel := filepath.Join(t.TempDir(), "model")
	cmd := exec.Command(os.Args[0], "-test.run=^TestVacuum_Peers$", "-test.timeout=120s")
	cmd.Env = append(os.Environ(), vacuumPeerDB+"="+dir, vacuumPeerModel+"="+peerModel)
	out := make(chan error, 1)
	go func() {
		text, err := cmd.CombinedOutput()
		assert.NoError(t, err, "the other process: %s", text)
		out <- err
	}()
	model := vacuumLoad(t, fx, 0, rounds, true)
	require.NoError(t, <-out)
	requireModel(t, fx, 0, model)
	stored, err := os.ReadFile(peerModel)
	require.NoError(t, err)
	var theirs vacuumModel
	require.NoError(t, json.Unmarshal(stored, &theirs))
	requireModel(t, fx, 1, theirs)
	require.NoError(t, fx.IntegrityCheck(ctx))
	report, err := fx.VerifyIntegrity(ctx)
	require.NoError(t, err)
	require.Empty(t, report.Errors)
}

// The copy is one snapshot, whatever another process commits beside it.
func TestVacuumInto_PeerWrites(t *testing.T) {
	if path := os.Getenv(vacuumPeerDB); path != "" {
		fx := newFixturePath(t, path)
		defer func() { fx.tmpDir = "" }() // the parent's
		changeAll(t, fx)
		return
	}
	skipIfInMemory(t, "two processes")
	fx := newFixture(t)
	c := vacuumColl(t, fx, "docs", 100)
	require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointPassive))
	requireIntoSnapshot(t, fx, c, func() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestVacuumInto_PeerWrites$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), vacuumPeerDB+"="+fx.tmpDir)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	})
	names, err := fx.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"renamed", "new"}, names)
	require.NoError(t, fx.IntegrityCheck(ctx))
}
