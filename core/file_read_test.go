package core

import (
	"bytes"
	"errors"
	"io"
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

func TestReadAheadServerRange(t *testing.T) {
	const block = 16 * 1024
	for _, tc := range []struct {
		name    string
		evicted bool
		want    Range
	}{
		{"ordinary read still prefetches", false, Range{0, 4 * block}},
		{"cache miss stops before evicted bytes", true, Range{0, block}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := cfg.DefaultFlags()
			flags.ReadAheadKB = 64
			fs := &Goofys{flags: flags, bufferPool: NewBufferPool(1024*1024, 0)}
			root := NewInode(fs, nil, "")
			remote := filledBuf(4*block, 42)
			requests := make(chan Range, 1)
			root.dir = &DirInodeData{cloud: &TestBackend{
				GetBlobFunc: func(in *GetBlobInput) (*GetBlobOutput, error) {
					end := in.Start + in.Count
					requests <- Range{in.Start, end}
					return &GetBlobOutput{Body: io.NopCloser(bytes.NewReader(remote[in.Start:end]))}, nil
				},
			}}
			inode := NewInode(fs, root, "test.bin")
			inode.Attributes.Size = uint64(len(remote))
			inode.knownSize = inode.Attributes.Size
			inode.buffers.helpers = &TestBLHelpers{}
			if tc.evicted {
				inode.CacheState = ST_MODIFIED
				inode.flushError = errors.New("unexpected multipart commit")
				inode.buffers.Add(2*block, filledBuf(2*block, 99), BUF_FLUSHED_FULL, false)
				inode.buffers.EvictFromMemory(inode.buffers.Get(4 * block))
			}

			data, n, err := NewFileHandle(inode).ReadFile(0, block)
			if err != nil || n != block || !bytes.Equal(bytes.Join(data, nil), remote[:block]) {
				t.Fatalf("read returned %d bytes, error %v", n, err)
			}
			select {
			case got := <-requests:
				if got != tc.want {
					t.Fatalf("requested S3 range %v, want %v", got, tc.want)
				}
			default:
				t.Fatal("cache miss did not issue a GET")
			}
		})
	}
}
