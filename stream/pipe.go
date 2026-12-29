package stream

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/apm1432/worker/config"
	"github.com/celestix/gotgproto"
	"github.com/gotd/td/tg"
	"go.uber.org/zap"
)

// calculateBlockSize chooses a Telegram-valid UploadGetFile chunk size.
// If STREAM_BLOCK_SIZE_KB is set in env (64/128/256/512/1024), honors it directly;
// otherwise uses fast auto sizing (1MB blocks for >= 4MB ranges) for smooth 2x playback.
func calculateBlockSize(start, end int64) int64 {
	if kb := config.NormalizeBlockSizeKB(config.C.StreamBlockSizeKB); kb > 0 {
		return int64(kb) * 1024
	}
	size := end - start + 1
	switch {
	case size < 256*1024:
		return 64 * 1024
	case size < 1024*1024:
		return 256 * 1024
	case size < 4*1024*1024:
		return 512 * 1024
	default:
		return 1024 * 1024
	}
}

// blockFetcherFunc is overridable in unit tests to simulate Telegram UploadGetFile.
type blockFetcherFunc func(ctx context.Context, offset int64, limit int) ([]byte, error)

// StreamPipe reads data from Telegram with a continuous sliding-window prefetcher.
// Implements io.ReadCloser.
type StreamPipe struct {
	ctx    context.Context
	cancel context.CancelFunc
	log    *zap.Logger

	client   *gotgproto.Client
	location tg.InputFileLocationClass
	fetchFn  blockFetcherFunc

	start      int64
	end        int64
	blockSize  int64
	totalBytes int64

	blockQueue   chan []byte
	currentBlock []byte
	blockOffset  int64
	bytesRead    int64

	closeOnce sync.Once
}

func NewStreamPipe(
	ctx context.Context,
	client *gotgproto.Client,
	location tg.InputFileLocationClass,
	start, end int64,
	log *zap.Logger,
) (io.ReadCloser, error) {
	return newStreamPipeWithFetcher(ctx, client, location, start, end, log, nil)
}

func newStreamPipeWithFetcher(
	ctx context.Context,
	client *gotgproto.Client,
	location tg.InputFileLocationClass,
	start, end int64,
	log *zap.Logger,
	fetchFn blockFetcherFunc,
) (*StreamPipe, error) {
	if start > end {
		return nil, fmt.Errorf("invalid range: start (%d) > end (%d)", start, end)
	}

	ctx, cancel := context.WithCancel(ctx)
	totalBytes := end - start + 1
	blockSize := calculateBlockSize(start, end)
	bufCount := config.C.StreamBufferCount
	if bufCount <= 0 {
		bufCount = 32
	}

	p := &StreamPipe{
		ctx:        ctx,
		cancel:     cancel,
		log:        log.Named("StreamPipe"),
		client:     client,
		location:   location,
		fetchFn:    fetchFn,
		start:      start,
		end:        end,
		blockSize:  blockSize,
		totalBytes: totalBytes,
		blockQueue: make(chan []byte, bufCount),
	}

	go p.prefetch()
	return p, nil
}

func (p *StreamPipe) Read(buf []byte) (n int, err error) {
	if p.bytesRead >= p.totalBytes {
		return 0, io.EOF
	}

	if p.blockOffset >= int64(len(p.currentBlock)) {
		select {
		case block, ok := <-p.blockQueue:
			if !ok {
				if p.bytesRead >= p.totalBytes {
					return 0, io.EOF
				}
				return 0, ErrPipeDrained
			}
			p.currentBlock = block
			p.blockOffset = 0
		case <-p.ctx.Done():
			return 0, p.ctx.Err()
		}
	}

	n = copy(buf, p.currentBlock[p.blockOffset:])
	p.blockOffset += int64(n)
	p.bytesRead += int64(n)
	return n, nil
}

func (p *StreamPipe) Close() error {
	p.closeOnce.Do(func() { p.cancel() })
	return nil
}

// prefetch runs a continuous sliding-window pipeline:
// Instead of waiting for an entire batch of N blocks to finish before starting block N+1,
// a pool of `concurrency` workers continuously fetches the next block as soon as ANY slot
// frees up, while the coordinator emits blocks strictly in order (0, 1, 2, ...) to blockQueue.
func (p *StreamPipe) prefetch() {
	defer close(p.blockQueue)

	alignedStart := p.start - (p.start % p.blockSize)
	leftTrim := p.start - alignedStart
	rightTrim := (p.end % p.blockSize) + 1
	totalBlocks := int((p.end - alignedStart + p.blockSize) / p.blockSize)
	if totalBlocks <= 0 {
		return
	}

	concurrency := config.C.StreamConcurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	if concurrency > totalBlocks {
		concurrency = totalBlocks
	}

	type blockRes struct {
		num  int
		data []byte
		err  error
	}

	// Bounded sliding window: at most `windowSize` blocks in-flight/buffered ahead of nextEmit
	// so memory stays bounded even on 512MB Koyeb/Render instances.
	windowSize := concurrency * 2
	if windowSize < 8 {
		windowSize = 8
	}
	if windowSize > 32 {
		windowSize = 32
	}

	jobs := make(chan int, concurrency)
	results := make(chan blockRes, windowSize)
	sem := make(chan struct{}, windowSize)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for blockNum := range jobs {
				blockOffset := alignedStart + int64(blockNum)*p.blockSize
				data, err := p.downloadBlockWithRetry(blockOffset)
				if err == nil {
					data = trimBlock(data, blockNum, totalBlocks, leftTrim, rightTrim)
				}
				select {
				case results <- blockRes{num: blockNum, data: data, err: err}:
				case <-p.ctx.Done():
					return
				}
			}
		}()
	}

	// Feeder goroutine: dispatches block numbers 0..totalBlocks-1 while respecting windowSize backpressure
	go func() {
		defer close(jobs)
		for blockNum := 0; blockNum < totalBlocks; blockNum++ {
			select {
			case sem <- struct{}{}:
			case <-p.ctx.Done():
				return
			}
			select {
			case jobs <- blockNum:
			case <-p.ctx.Done():
				return
			}
		}
	}()

	// Reorder buffer: delivers blocks strictly in order 0, 1, 2, ...
	pending := make(map[int][]byte, windowSize)
	nextEmit := 0

	// On normal completion, do NOT call p.cancel() — let Read() drain all buffered blocks from blockQueue to EOF!
	// Only cancel on error so in-flight workers abort immediately.
	defer wg.Wait()

	for nextEmit < totalBlocks {
		select {
		case res := <-results:
			if res.err != nil {
				if p.ctx.Err() == nil {
					p.log.Error("block fetch failed", zap.Int("block", res.num), zap.Error(res.err))
				}
				p.cancel()
				return
			}
			if res.data == nil {
				p.log.Error("unexpected nil block, aborting", zap.Int("block", res.num))
				p.cancel()
				return
			}
			pending[res.num] = res.data

			// Flush all contiguous ready blocks in order
			for {
				data, ready := pending[nextEmit]
				if !ready {
					break
				}
				delete(pending, nextEmit)
				select {
				case <-sem:
				default:
				}
				select {
				case p.blockQueue <- data:
					nextEmit++
				case <-p.ctx.Done():
					return
				}
			}
		case <-p.ctx.Done():
			return
		}
	}
}

func trimBlock(data []byte, blockNum, totalBlocks int, leftTrim, rightTrim int64) []byte {
	dataLen := int64(len(data))
	lt, rt := leftTrim, rightTrim
	if totalBlocks == 1 {
		if dataLen < rt {
			rt = dataLen
		}
		if lt > rt {
			lt = rt
		}
		return data[lt:rt]
	}
	if blockNum == 0 {
		if lt > dataLen {
			lt = dataLen
		}
		return data[lt:]
	}
	if blockNum == totalBlocks-1 {
		if dataLen > rt {
			return data[:rt]
		}
	}
	return data
}

func (p *StreamPipe) downloadBlockWithRetry(offset int64) ([]byte, error) {
	var lastErr error
	backoff := 100 * time.Millisecond
	const maxBackoff = 15 * time.Second

	retries := config.C.StreamMaxRetries
	if retries <= 0 {
		retries = 3
	}
	timeoutSec := config.C.StreamTimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = 20
	}

	for attempt := 0; attempt < retries; attempt++ {
		if p.ctx.Err() != nil {
			return nil, p.ctx.Err()
		}

		ctx, cancel := context.WithTimeout(p.ctx, time.Duration(timeoutSec)*time.Second)
		data, err := p.downloadBlock(ctx, offset)
		cancel()

		if err == nil {
			return data, nil
		}
		lastErr = err

		if p.ctx.Err() != nil {
			return nil, p.ctx.Err()
		}

		select {
		case <-time.After(backoff):
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		case <-p.ctx.Done():
			return nil, p.ctx.Err()
		}
	}

	return nil, fmt.Errorf("%w: %v", ErrMaxRetriesExceeded, lastErr)
}

func (p *StreamPipe) downloadBlock(ctx context.Context, offset int64) ([]byte, error) {
	if p.fetchFn != nil {
		return p.fetchFn(ctx, offset, int(p.blockSize))
	}
	res, err := p.client.API().UploadGetFile(ctx, &tg.UploadGetFileRequest{
		Offset:   offset,
		Limit:    int(p.blockSize),
		Location: p.location,
	})
	if err != nil {
		return nil, err
	}

	switch result := res.(type) {
	case *tg.UploadFile:
		return result.Bytes, nil
	case *tg.UploadFileCDNRedirect:
		return nil, fmt.Errorf("CDN redirect not supported (DC %d)", result.DCID)
	default:
		return nil, fmt.Errorf("unexpected response type: %T", res)
	}
}
