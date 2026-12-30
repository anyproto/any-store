//go:build unix

package btree

import "syscall"

const noFollow = syscall.O_NOFOLLOW
