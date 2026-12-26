// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/golang/glog"
)

// RangeFetcher downloads bytes [offset, offset+length) of remoteID into a
// slice of length <= length.
type RangeFetcher func(ctx context.Context, remoteID string, offset, length int64) ([]byte, error)

type blockKey struct {
	remoteID string
	index    int64
}

type blockEntry struct {
	key     blockKey
	data    []byte
	valid   int // bytes populated in data
	dirty   bool
	loading bool
	done    chan struct{}
	err     error
	elem    *list.Element
}

// MemoryBuffers manages a fixed-capacity LRU pool of memory blocks used for
// streaming large files with read-ahead and optional buffered writes.
type MemoryBuffers struct {
	blockSize int
	maxBlocks int
	readAhead int
	debug     bool

	mu      sync.Mutex
	blocks  map[blockKey]*blockEntry
	lru     *list.List // front = MRU, back = LRU
	closed  bool
	prefSem chan struct{}
	wg      sync.WaitGroup
}

// NewMemoryBuffers constructs a MemoryBuffers pool with blockSize bytes per
// block, total memory budget maxMemoryBytes, and readAhead prefetch blocks.
func NewMemoryBuffers(blockSize, maxMemoryBytes, readAhead int, debug bool) *MemoryBuffers {
	if blockSize < 128*1024 {
		blockSize = 128 * 1024
	}
	maxBlocks := maxMemoryBytes / blockSize
	if maxBlocks < 1 {
		maxBlocks = 1
	}
	semSize := readAhead
	if semSize < 1 {
		semSize = 1
	}
	return &MemoryBuffers{
		blockSize: blockSize,
		maxBlocks: maxBlocks,
		readAhead: readAhead,
		debug:     debug,
		blocks:    make(map[blockKey]*blockEntry, maxBlocks),
		lru:       list.New(),
		prefSem:   make(chan struct{}, semSize),
	}
}

// Close waits for any in-flight read-ahead prefetch goroutines to complete.
func (m *MemoryBuffers) Close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.wg.Wait()
}

// ReadAt reads len(dst) bytes from remoteID (of total fileSize) starting at
// offset, serving hits from memory, coalescing concurrent misses per block,
// and launching asynchronous read-ahead prefetches.
func (m *MemoryBuffers) ReadAt(ctx context.Context, remoteID string, fileSize int64, dst []byte, offset int64, fetch RangeFetcher) (int, error) {
	if offset >= fileSize || len(dst) == 0 {
		return 0, nil
	}
	want := len(dst)
	if offset+int64(want) > fileSize {
		want = int(fileSize - offset)
	}
	copied := 0
	for copied < want {
		pos := offset + int64(copied)
		bIdx := pos / int64(m.blockSize)
		bOff := int(pos % int64(m.blockSize))

		entry, err := m.getOrFetchBlock(ctx, remoteID, bIdx, fileSize, fetch)
		if err != nil {
			return copied, err
		}

		m.mu.Lock()
		avail := entry.valid - bOff
		if avail <= 0 {
			m.mu.Unlock()
			break
		}
		n := want - copied
		if n > avail {
			n = avail
		}
		copy(dst[copied:copied+n], entry.data[bOff:bOff+n])
		m.mu.Unlock()
		copied += n

		// Trigger sequential read-ahead for subsequent blocks.
		m.scheduleReadAhead(remoteID, bIdx, fileSize, fetch)
	}
	return copied, nil
}

// WriteAt writes src into memory blocks for remoteID at offset, marking blocks
// dirty. Dirty blocks are written back to cachePath on FlushFile or eviction.
func (m *MemoryBuffers) WriteAt(remoteID, cachePath string, src []byte, offset int64) (int, error) {
	written := 0
	for written < len(src) {
		pos := offset + int64(written)
		bIdx := pos / int64(m.blockSize)
		bOff := int(pos % int64(m.blockSize))
		chunk := len(src) - written
		if bOff+chunk > m.blockSize {
			chunk = m.blockSize - bOff
		}

		m.mu.Lock()
		key := blockKey{remoteID: remoteID, index: bIdx}
		entry, ok := m.blocks[key]
		if !ok {
			if err := m.evictIfNeededLocked(cachePath); err != nil {
				m.mu.Unlock()
				return written, err
			}
			entry = &blockEntry{
				key:  key,
				data: make([]byte, m.blockSize),
			}
			// Seed from existing cache file on disk if present.
			if f, err := os.Open(cachePath); err == nil {
				n, _ := f.ReadAt(entry.data, bIdx*int64(m.blockSize))
				entry.valid = n
				f.Close()
			}
			entry.elem = m.lru.PushFront(entry)
			m.blocks[key] = entry
		} else {
			m.lru.MoveToFront(entry.elem)
		}
		copy(entry.data[bOff:bOff+chunk], src[written:written+chunk])
		if bOff+chunk > entry.valid {
			entry.valid = bOff + chunk
		}
		entry.dirty = true
		m.mu.Unlock()

		written += chunk
	}
	return written, nil
}

// FlushFile writes all dirty memory blocks for remoteID to cachePath.
func (m *MemoryBuffers) FlushFile(remoteID, cachePath string) error {
	m.mu.Lock()
	var dirty []*blockEntry
	for k, e := range m.blocks {
		if k.remoteID == remoteID && e.dirty {
			dirty = append(dirty, e)
		}
	}
	if len(dirty) == 0 {
		m.mu.Unlock()
		return nil
	}
	f, err := os.OpenFile(cachePath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	defer f.Close()
	for _, e := range dirty {
		if _, err := f.WriteAt(e.data[:e.valid], e.key.index*int64(m.blockSize)); err != nil {
			m.mu.Unlock()
			return err
		}
		e.dirty = false
	}
	m.mu.Unlock()
	return nil
}

// InvalidateFile drops all cached blocks belonging to remoteID.
func (m *MemoryBuffers) InvalidateFile(remoteID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, e := range m.blocks {
		if k.remoteID == remoteID && !e.loading {
			m.lru.Remove(e.elem)
			delete(m.blocks, k)
		}
	}
}

func (m *MemoryBuffers) getOrFetchBlock(ctx context.Context, remoteID string, bIdx, fileSize int64, fetch RangeFetcher) (*blockEntry, error) {
	key := blockKey{remoteID: remoteID, index: bIdx}

	m.mu.Lock()
	if existing, ok := m.blocks[key]; ok {
		m.lru.MoveToFront(existing.elem)
		if !existing.loading {
			m.mu.Unlock()
			return existing, nil
		}
		done := existing.done
		m.mu.Unlock()
		select {
		case <-done:
			m.mu.Lock()
			err := existing.err
			m.mu.Unlock()
			return existing, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	_ = m.evictIfNeededLocked("")
	entry := &blockEntry{
		key:     key,
		loading: true,
		done:    make(chan struct{}),
	}
	entry.elem = m.lru.PushFront(entry)
	m.blocks[key] = entry
	m.mu.Unlock()

	start := bIdx * int64(m.blockSize)
	length := int64(m.blockSize)
	if start+length > fileSize {
		length = fileSize - start
	}
	data, err := fetch(ctx, remoteID, start, length)

	m.mu.Lock()
	entry.loading = false
	entry.err = err
	if err == nil {
		buf := make([]byte, m.blockSize)
		copy(buf, data)
		entry.data = buf
		entry.valid = len(data)
	} else {
		m.lru.Remove(entry.elem)
		delete(m.blocks, key)
	}
	close(entry.done)
	m.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return entry, nil
}

func (m *MemoryBuffers) scheduleReadAhead(remoteID string, currentIdx, fileSize int64, fetch RangeFetcher) {
	if m.readAhead <= 0 {
		return
	}
	maxBlock := (fileSize - 1) / int64(m.blockSize)
	for i := 1; i <= m.readAhead; i++ {
		nextIdx := currentIdx + int64(i)
		if nextIdx > maxBlock {
			break
		}
		key := blockKey{remoteID: remoteID, index: nextIdx}
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return
		}
		_, exists := m.blocks[key]
		m.mu.Unlock()
		if exists {
			continue
		}

		select {
		case m.prefSem <- struct{}{}:
			m.wg.Add(1)
			go func(idx int64) {
				defer func() {
					<-m.prefSem
					m.wg.Done()
				}()
				_, err := m.getOrFetchBlock(context.Background(), remoteID, idx, fileSize, fetch)
				if err != nil && m.debug {
					glog.V(2).Infof("cache: read-ahead %s block %d failed: %v", remoteID, idx, err)
				}
			}(nextIdx)
		default:
			// Prefetch workers already saturated.
			return
		}
	}
}

func (m *MemoryBuffers) evictIfNeededLocked(cachePath string) error {
	for len(m.blocks) >= m.maxBlocks {
		var victim *blockEntry
		for el := m.lru.Back(); el != nil; el = el.Prev() {
			cand := el.Value.(*blockEntry)
			if cand.loading {
				continue
			}
			if cand.dirty && cachePath == "" {
				continue
			}
			victim = cand
			break
		}
		if victim == nil {
			return errors.New("cache: all memory buffers busy")
		}
		if victim.dirty {
			f, err := os.OpenFile(cachePath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return fmt.Errorf("cache: flushing dirty block on eviction: %w", err)
			}
			_, werr := f.WriteAt(victim.data[:victim.valid], victim.key.index*int64(m.blockSize))
			cerr := f.Close()
			if werr != nil {
				return werr
			}
			if cerr != nil {
				return cerr
			}
		}
		m.lru.Remove(victim.elem)
		delete(m.blocks, victim.key)
	}
	return nil
}
