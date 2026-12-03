//go:build race

package btree

// raceEnabled reports that the race detector is on: it allocates, so
// allocation counts are not tested under it.
const raceEnabled = true
