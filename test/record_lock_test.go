//go:build unix

package test

import (
	"os"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// recordLockEnv is the DB-file lock of the suite, and of the processes it starts:
// 1 the record lock of Android (make test-record-lock), 0 a flock, else the
// platform's.
const recordLockEnv = "ANYSTORE_TEST_RECORD_LOCK"

func init() {
	if env := os.Getenv(recordLockEnv); env != "" {
		btree.UseRecordLockForTest(env == "1")
	}
}
