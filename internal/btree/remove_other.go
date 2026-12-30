//go:build !windows

package btree

// removeRetryErrs is empty: a delete is tried once, as in unixDelete
// (os_unix.c:6841-6851). A variable for the tests.
var removeRetryErrs []error
