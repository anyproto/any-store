package btree

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPack_MatchesSQLite: pack makes the decisions of balance_nonroot
// (btree.c:8545-8631).
func TestPack_MatchesSQLite(t *testing.T) {
	data, err := os.ReadFile("testdata/sqlite_pack.txt")
	require.NoError(t, err)
	n := 0
	for line := range strings.Lines(string(data)) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		in, want, ok := strings.Cut(strings.TrimSpace(line), " = ")
		require.True(t, ok, line)
		r := strings.NewReader(in)
		next := func() (v int) {
			_, err := fmt.Fscan(r, &v)
			require.NoError(t, err)
			return v
		}
		pk, skip, space, cells := packing{n: next()}, 1-next(), next(), make([]cellRef, next())
		for i := range pk.n {
			pk.cnt[i], pk.sz[i] = next(), next()
		}
		for i := range cells {
			cells[i].size = uint32(next())
		}
		got := "corrupt"
		if err := pk.pack(cells, space, skip); err == nil {
			got = strings.Trim(fmt.Sprint(append([]int{pk.n}, pk.cnt[:pk.n]...)), "[]")
			start := 0
			for i, end := range pk.cnt[:pk.n] {
				sz := 0
				for _, c := range cells[start:end] {
					sz += int(c.size) + 2
				}
				require.Equal(t, sz, pk.sz[i], line)
				start = end + skip
			}
		}
		require.Equal(t, want, got, line)
		n++
	}
	require.Greater(t, n, 300)
}

// TestPack_TooManyPages: the cells of three siblings never need a sixth page,
// unless some of them share bytes (btree.c:8551).
func TestPack_TooManyPages(t *testing.T) {
	for cells, want := range map[int]error{5: nil, 6: ErrCorrupt} {
		pk := packing{n: 1}
		pk.cnt[0], pk.sz[0] = cells, cells*500
		require.ErrorIs(t, pk.pack(slices.Repeat([]cellRef{{size: 498}}, cells), 504, 0), want)
	}
}
