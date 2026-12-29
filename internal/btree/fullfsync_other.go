//go:build (unix && !darwin) || wasip1

package btree

import "syscall"

// fullFsync is an fsync: only Darwin has another one.
func fullFsync(fd int) error { return syscall.Fsync(fd) }
