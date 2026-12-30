package btree

import (
	"errors"
	"slices"
	"time"
)

// removeRetries is how often a delete that failed is tried again, and removeRetryDelay
// the pause before the first of these; each one after it is longer by as much. They are
// SQLITE_WIN32_IOERR_RETRY and SQLITE_WIN32_IOERR_RETRY_DELAY (os_win.c:2075-2080). The
// pause is a variable for the tests.
const removeRetries = 10

var removeRetryDelay = 25 * time.Millisecond

// removeJournal deletes the creation journal name, which this process has closed.
// Windows refuses to delete a file that another program has open, unless that one allows
// it, and a virus scanner or an indexer often opens a new file for a moment. So the
// delete is tried again after the errors that can go away (removeRetryErrs), for 1.4 s
// in all.
// ~ winDelete (os_win.c:5573-5658) and winRetryIoerr (os_win.c:2115-2139)
func removeJournal(name string) error {
	for n := 1; ; n++ {
		err := osRemove(name)
		if n > removeRetries || !slices.ContainsFunc(removeRetryErrs, func(e error) bool { return errors.Is(err, e) }) {
			return err
		}
		time.Sleep(time.Duration(n) * removeRetryDelay)
	}
}
