package streamfs

import (
	"container/list"
	"context"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// Cache keeps recently read blocks in memory, shared by every handle of
// every mount one daemon serves. Opening a photo is rarely one read: a viewer
// probes the header, a thumbnailer reads it, then the viewer opens it again
// to decode, and each open used to fetch every byte from the holder again.
// Over a slow link that tripled the wait for a picture.
//
// That reuse happens within seconds, so the cache is short-lived: a block
// nobody has read for the idle window is dropped, and once enough is dropped
// the memory goes back to the operating system. It used to be 192 MiB per
// mount, kept for as long as the daemon ran: a machine streaming four stores
// held most of a gigabyte for files read once, hours earlier.
//
// Blocks are keyed by blob - the hash of the file's content - so a cached
// block can never be stale: a changed file is a different blob.
//
// A nil *Cache is valid and keeps nothing: every read goes to the holder.
type Cache struct {
	mu    sync.Mutex
	max   int64
	idle  time.Duration
	size  int64
	order *list.List // front is most recently used
	items map[blockKey]*list.Element

	stop     chan struct{}
	stopOnce sync.Once
}

type blockKey struct {
	blob  string
	block int64
}

type cached struct {
	key  blockKey
	data []byte
	used time.Time
}

// releaseBytes is how much an expiry pass must drop before the memory is
// handed back to the operating system at once. Go returns freed memory on
// its own only gradually, so an emptied cache otherwise kept showing as the
// daemon's resident size for minutes.
const releaseBytes = 16 << 20

// NewCache makes a cache bounded to max bytes in total, dropping blocks
// unread for idle (never, when idle is zero). A max of zero or less is no
// cache at all: it returns nil. Close stops its expiry.
func NewCache(max int64, idle time.Duration) *Cache {
	if max <= 0 {
		return nil
	}
	c := &Cache{
		max:   max,
		idle:  idle,
		order: list.New(),
		items: map[blockKey]*list.Element{},
		stop:  make(chan struct{}),
	}
	if idle > 0 {
		go c.expireLoop()
	}
	return c
}

// Close stops the cache's expiry and drops what it holds.
func (c *Cache) Close() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() { close(c.stop) })
	c.mu.Lock()
	c.order.Init()
	clear(c.items)
	c.size = 0
	c.mu.Unlock()
}

// CacheStats is what a cache holds right now.
type CacheStats struct {
	Bytes  int64
	Blocks int
	Max    int64
	Idle   time.Duration
}

// Stats reports what the cache holds; a nil cache holds nothing.
func (c *Cache) Stats() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return CacheStats{Bytes: c.size, Blocks: len(c.items), Max: c.max, Idle: c.idle}
}

func (c *Cache) expireLoop() {
	every := min(max(c.idle/4, time.Second), 15*time.Second)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case now := <-t.C:
			if c.expire(now.Add(-c.idle)) >= releaseBytes {
				debug.FreeOSMemory()
			}
		}
	}
}

// expire drops every block last read before cutoff and returns the bytes
// dropped. The list is in order of use, so it stops at the first fresh one.
func (c *Cache) expire(cutoff time.Time) (freed int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.order.Back(); el != nil; el = c.order.Back() {
		old := el.Value.(*cached)
		if old.used.After(cutoff) {
			break
		}
		c.order.Remove(el)
		delete(c.items, old.key)
		c.size -= int64(len(old.data))
		freed += int64(len(old.data))
	}
	return freed
}

func (c *Cache) get(blob string, block int64) ([]byte, bool) {
	if c == nil || blob == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[blockKey{blob, block}]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	it := el.Value.(*cached)
	it.used = time.Now()
	return it.data, true
}

func (c *Cache) put(blob string, block int64, data []byte) {
	if c == nil || blob == "" || int64(len(data)) > c.max {
		return
	}
	key := blockKey{blob, block}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		el.Value.(*cached).used = now
		return
	}
	c.items[key] = c.order.PushFront(&cached{key: key, data: data, used: now})
	c.size += int64(len(data))
	for c.size > c.max {
		el := c.order.Back()
		old := el.Value.(*cached)
		c.order.Remove(el)
		delete(c.items, old.key)
		c.size -= int64(len(old.data))
	}
}

// Urgency. A readahead block is fetched before anyone needs it; once a reader
// is blocked on it, it is urgent. The fetcher learns which through the
// context, and can let urgent fetches go first when it has to queue them -
// otherwise the block a viewer is waiting on sits behind speculative reads
// of a file it already moved past.
type urgencyKey struct{}

func withUrgency(ctx context.Context, flag *atomic.Bool) context.Context {
	return context.WithValue(ctx, urgencyKey{}, flag)
}

// Urgent reports whether a reader is blocked on the fetch ctx belongs to
// right now. It can change from false to true while the fetch waits. A fetch
// that carries no hint is urgent.
func Urgent(ctx context.Context) bool {
	flag, ok := ctx.Value(urgencyKey{}).(*atomic.Bool)
	return !ok || flag.Load()
}
