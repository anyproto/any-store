//go:build !unix

package btree

// noFollow is nothing where there is no such flag (os_unix.c:351-353).
const noFollow = 0
