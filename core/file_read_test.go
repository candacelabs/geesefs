package core

import (
	"bytes"
	"errors"
	"testing"

	"github.com/yandex-cloud/geesefs/core/cfg"
)

func TestReadAheadPastEvictedPart(t *testing.T) {
	const block = 16 * 1024
	fs := &Goofys{flags: &cfg.FlagStorage{ReadAheadKB: 64, LargeReadCutoffKB: 1024}}
	inode := NewInode(fs, nil, "test.bin")
	inode.CacheState = ST_MODIFIED
	inode.Attributes.Size = 2 * block
	inode.buffers.helpers = &TestBLHelpers{}

	// An uploaded part has left RAM. Only its first block has been rewritten.
	inode.buffers.Add(0, make([]byte, 2*block), BUF_FLUSHED_FULL, false)
	inode.buffers.EvictFromMemory(inode.buffers.Get(2 * block))
	want := filledBuf(block, 219)
	inode.buffers.Add(0, want, BUF_DIRTY, false)

	// Make any attempt to finalize the upload observable without an S3 server.
	flushErr := errors.New("multipart upload failed")
	inode.flushError = flushErr
	data, n, err := NewFileHandle(inode).ReadFile(0, block)
	if err != nil {
		t.Fatalf("reading the cached block triggered a flush: %v", err)
	}
	if n != block || !bytes.Equal(bytes.Join(data, nil), want) {
		t.Fatal("read did not return the rewritten block")
	}

	// Extending the requested range by one byte must still require the upload.
	if _, _, err := NewFileHandle(inode).ReadFile(0, block+1); err != flushErr {
		t.Fatalf("read spanning the evicted part returned %v, want %v", err, flushErr)
	}
}
