//go:build !unix

package btree

// noFollow is nothing on Windows and in WebAssembly: a link is followed there
// (os_unix.c:351-353).
const noFollow = 0
