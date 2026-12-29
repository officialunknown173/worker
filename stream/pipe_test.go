package stream

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/apm1432/worker/config"
	"go.uber.org/zap"
)

func TestCalculateBlockSizeAutoAndConfigurable(t *testing.T) {
	orig := config.C.StreamBlockSizeKB
	t.Cleanup(func() { config.C.StreamBlockSizeKB = orig })

	// 1. Auto mode (0): >= 4MB uses 1MB blocks
	config.C.StreamBlockSizeKB = 0
	if got := calculateBlockSize(0, 100*1024-1); got != 64*1024 {
		t.Fatalf("expected 64KB, got %d", got)
	}
	if got := calculateBlockSize(0, 5*1024*1024-1); got != 1024*1024 {
		t.Fatalf("expected 1MB for 5MB range, got %d", got)
	}

	// 2. Custom STREAM_BLOCK_SIZE_KB=512
	config.C.StreamBlockSizeKB = 512
	if got := calculateBlockSize(0, 50*1024*1024-1); got != 512*1024 {
		t.Fatalf("expected 512KB custom block size, got %d", got)
	}

	// 3. Invalid/non-power-of-two value safely snaps to Telegram-valid limit (e.g., 300 -> 512, 2048 -> 1024)
	config.C.StreamBlockSizeKB = 300
	if got := calculateBlockSize(0, 10*1024*1024-1); got != 512*1024 {
		t.Fatalf("expected 300KB to snap to 512KB, got %d", got)
	}
	config.C.StreamBlockSizeKB = 2048
	if got := calculateBlockSize(0, 10*1024*1024-1); got != 1024*1024 {
		t.Fatalf("expected 2048KB to cap at 1024KB, got %d", got)
	}
}

func TestSlidingWindowPrefetchOutOfOrderIntegrity(t *testing.T) {
	origKB := config.C.StreamBlockSizeKB
	origConc := config.C.StreamConcurrency
	origBuf := config.C.StreamBufferCount
	t.Cleanup(func() {
		config.C.StreamBlockSizeKB = origKB
		config.C.StreamConcurrency = origConc
		config.C.StreamBufferCount = origBuf
	})

	config.C.StreamBlockSizeKB = 64
	config.C.StreamConcurrency = 8
	config.C.StreamBufferCount = 32

	// 1.5MB mock video file with deterministic byte pattern
	totalSize := 1500 * 1024
	mockFile := make([]byte, totalSize)
	for i := range mockFile {
		mockFile[i] = byte((i*31 + 7) % 251)
	}

	// Simulate out-of-order Telegram latency: even blocks take 25ms, odd blocks instant
	fetcher := func(ctx context.Context, offset int64, limit int) ([]byte, error) {
		if (offset/int64(limit))%2 == 0 {
			time.Sleep(25 * time.Millisecond)
		}
		end := int(offset) + limit
		if end > len(mockFile) {
			end = len(mockFile)
		}
		out := make([]byte, end-int(offset))
		copy(out, mockFile[offset:end])
		return out, nil
	}

	// Unaligned range in the middle of the file
	start := int64(13337)
	end := int64(1234567)

	pipe, err := newStreamPipeWithFetcher(context.Background(), nil, nil, start, end, zap.NewNop(), fetcher)
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close()

	got, err := io.ReadAll(pipe)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	want := mockFile[start : end+1]
	if !bytes.Equal(got, want) {
		t.Fatalf("byte mismatch: got %d bytes, want %d bytes", len(got), len(want))
	}
}
