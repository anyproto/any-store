package btree

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"
)

func TestCksumCodec_Overhead(t *testing.T) {
	c := newCksumCodec()
	if got := c.Overhead(); got != 16 {
		t.Fatalf("Overhead() = %d, want 16", got)
	}
}

func TestCksumCodec_RoundTrip(t *testing.T) {
	c := newCksumCodec()
	pageSize := 4096
	src := make([]byte, pageSize)
	for i := range src {
		src[i] = byte(i)
	}
	dst := make([]byte, pageSize)
	var s aeadScratch
	out, err := c.Encrypt(dst, src, 2, &s)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if len(out) != pageSize {
		t.Fatalf("Encrypt len = %d, want %d", len(out), pageSize)
	}
	h := xxh3.Hash128(out[:pageSize-16])
	var want [16]byte
	putUint128LE(want[:], h)
	if !bytes.Equal(out[pageSize-16:], want[:]) {
		t.Fatalf("trailer = %x, want %x", out[pageSize-16:], want)
	}
	dst2 := make([]byte, pageSize)
	plain, err := c.Decrypt(dst2, out, 2, &s, nil)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Equal(plain[:pageSize-16], src[:pageSize-16]) {
		t.Fatal("Decrypt body mismatch")
	}
}

func TestCksumCodec_TamperReturnsErr(t *testing.T) {
	c := newCksumCodec()
	pageSize := 4096
	src := make([]byte, pageSize)
	for i := range src {
		src[i] = byte(i)
	}
	dst := make([]byte, pageSize)
	var s aeadScratch
	out, _ := c.Encrypt(dst, src, 2, &s)
	out[100] ^= 0x01
	dst2 := make([]byte, pageSize)
	if _, err := c.Decrypt(dst2, out, 2, &s, nil); !errors.Is(err, ErrPageIntegrity) {
		t.Fatalf("Decrypt: want ErrPageIntegrity, got %v", err)
	}
}

func TestCksumCodec_VerifyOff_NoError(t *testing.T) {
	c := newCksumCodec()
	c.SetVerify(false)
	pageSize := 4096
	src := make([]byte, pageSize)
	dst := make([]byte, pageSize)
	var s aeadScratch
	out, _ := c.Encrypt(dst, src, 2, &s)
	out[100] ^= 0x01
	dst2 := make([]byte, pageSize)
	if _, err := c.Decrypt(dst2, out, 2, &s, nil); err != nil {
		t.Fatalf("verify-off: want nil err, got %v", err)
	}
}

// A strict scratch refuses the page whatever the codec's flag says, and only
// for the reads made with it.
func TestCksumCodec_VerifyOff_StrictScratch(t *testing.T) {
	c := newCksumCodec()
	c.SetVerify(false)
	src, dst, plain := make([]byte, 4096), make([]byte, 4096), make([]byte, 4096)
	out, err := c.Encrypt(dst, src, 2, nil)
	require.NoError(t, err)
	strict := &aeadScratch{strict: true}
	_, err = c.Decrypt(plain, out, 2, strict, nil)
	require.NoError(t, err)

	out[100] ^= 0x01
	_, err = c.Decrypt(plain, out, 2, strict, nil)
	require.ErrorIs(t, err, ErrPageIntegrity)
	for _, s := range []*aeadScratch{nil, {}} {
		_, err = c.Decrypt(plain, out, 2, s, nil)
		require.NoError(t, err)
	}
}

func TestCksumCodec_OnErrorCallback(t *testing.T) {
	c := newCksumCodec()
	var fired uint32
	var gotPgno uint32
	onError := func(pgno uint32, _ error) {
		atomic.StoreUint32(&fired, 1)
		atomic.StoreUint32(&gotPgno, pgno)
	}
	pageSize := 4096
	src := make([]byte, pageSize)
	dst := make([]byte, pageSize)
	var s aeadScratch
	out, _ := c.Encrypt(dst, src, 17, &s)
	out[200] ^= 0x01
	dst2 := make([]byte, pageSize)
	_, _ = c.Decrypt(dst2, out, 17, &s, onError)
	if atomic.LoadUint32(&fired) != 1 {
		t.Fatal("onError did not fire")
	}
	if got := atomic.LoadUint32(&gotPgno); got != 17 {
		t.Fatalf("onError pgno = %d, want 17", got)
	}
}

func TestCksumCodec_OnError_FiresWhenVerifyOff(t *testing.T) {
	c := newCksumCodec()
	c.SetVerify(false)
	var fired uint32
	onError := func(uint32, error) { atomic.StoreUint32(&fired, 1) }
	pageSize := 4096
	src := make([]byte, pageSize)
	dst := make([]byte, pageSize)
	var s aeadScratch
	out, _ := c.Encrypt(dst, src, 1, &s)
	out[300] ^= 0x80
	dst2 := make([]byte, pageSize)
	if _, err := c.Decrypt(dst2, out, 1, &s, onError); err != nil {
		t.Fatalf("verify-off should suppress err, got %v", err)
	}
	if atomic.LoadUint32(&fired) != 1 {
		t.Fatal("onError should fire even with verify off")
	}
}

func TestVerifyPageChecksum_GoodPage(t *testing.T) {
	page := make([]byte, 4096)
	for i := range page[:4080] {
		page[i] = byte(i)
	}
	StampPageChecksum(page)
	if !VerifyPageChecksum(page) {
		t.Fatal("good page reported as bad")
	}
}

func TestVerifyPageChecksum_BadPage(t *testing.T) {
	page := make([]byte, 4096)
	StampPageChecksum(page)
	page[100] ^= 0xff
	if VerifyPageChecksum(page) {
		t.Fatal("corrupted page reported as good")
	}
}

// A buffer whose length is not a page size fails, even with a valid trailer:
// the 100 bytes are stamped first, so only the size check can refuse them.
func TestVerifyPageChecksum_RejectsBadSize(t *testing.T) {
	buf := make([]byte, 100)
	for i := range buf {
		buf[i] = byte(i)
	}
	StampPageChecksum(buf)
	if VerifyPageChecksum(buf) {
		t.Fatal("non-page-sized buffer should not pass")
	}
}
