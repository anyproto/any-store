//go:build unix

package test

import (
	"os"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// recordLockEnv=1 (make test-record-lock) runs the suite, and the processes it
// starts, with the DB-file lock of Android.
const recordLockEnv = "ANYSTORE_TEST_RECORD_LOCK"

func init() {
	if os.Getenv(recordLockEnv) == "1" {
		btree.UseRecordLockForTest(true)
	}
}
