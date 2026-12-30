//go:build !unix && !windows

package btree

// platformDBLock returns no lock: these targets (wasm/js) have none another
// process would see. They run with InProcess=true forced (db.go via
// hasMmapShm=false) and have no second-process notion.
func platformDBLock() dbFileLock { return noLock{} }

type noLock struct{}

func (noLock) shared(fileHandle) error    { return nil }
func (noLock) exclusive(fileHandle) error { return nil }
func (noLock) unlock(fileHandle) error    { return nil }
func (noLock) holder(fileHandle) int      { return 0 }
func (noLock) perProcess() bool           { return false }
