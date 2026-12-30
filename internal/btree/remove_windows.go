//go:build windows

package btree

import "golang.org/x/sys/windows"

// removeRetryErrs are the errors after which a delete is tried again.
// ~ winIoerrCanRetry1 (os_win.c:2101-2107)
var removeRetryErrs = []error{
	windows.ERROR_ACCESS_DENIED,
	windows.ERROR_SHARING_VIOLATION,
	windows.ERROR_LOCK_VIOLATION,
	windows.ERROR_DEV_NOT_EXIST,
	windows.ERROR_NETNAME_DELETED,
	windows.ERROR_SEM_TIMEOUT,
	windows.ERROR_NETWORK_UNREACHABLE,
}
