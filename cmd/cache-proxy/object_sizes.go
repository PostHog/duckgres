package main

import (
	"crypto/sha256"
	"sync"
)

// defaultObjectSizeGenerationEntries bounds one generation of the object-size
// map. Two generations are kept, so the map holds at most twice this many
// entries: 524,288, which measures about 48 MB of heap.
const defaultObjectSizeGenerationEntries = 1 << 18

// objectSizeCache remembers validated complete object lengths per tenant
// scope and URL.
//
// The scope is part of the key, as for every piece of per-object state: a
// size is object metadata and is scoped like the bytes are.
//
// The map is bounded because the scope changes with every issued credential
// set, so the key space grows with time and not with the number of objects.
// It keeps two generations: writes go to the current one, and when that
// fills up it becomes the previous one. A size that is dropped costs only an
// exact Content-Range total or an early 416; the origin still answers.
type objectSizeCache struct {
	mu sync.Mutex
	// generationEntries overrides the default bound in tests.
	generationEntries int
	current           map[[sha256.Size]byte]int64
	previous          map[[sha256.Size]byte]int64
}

func objectSizeKey(scope, url string) [sha256.Size]byte {
	return sha256.Sum256([]byte(scope + "\x00" + url))
}

func (c *objectSizeCache) remember(scope, url string, size int64) {
	if size < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeLocked(objectSizeKey(scope, url), size)
}

func (c *objectSizeCache) storeLocked(key [sha256.Size]byte, size int64) {
	limit := c.generationEntries
	if limit <= 0 {
		limit = defaultObjectSizeGenerationEntries
	}
	if c.current == nil {
		c.current = make(map[[sha256.Size]byte]int64)
	}
	if _, ok := c.current[key]; !ok && len(c.current) >= limit {
		c.previous = c.current
		c.current = make(map[[sha256.Size]byte]int64)
	}
	c.current[key] = size
}

func (c *objectSizeCache) known(scope, url string) (int64, bool) {
	key := objectSizeKey(scope, url)
	c.mu.Lock()
	defer c.mu.Unlock()
	if size, ok := c.current[key]; ok {
		return size, true
	}
	size, ok := c.previous[key]
	if ok {
		// Still in use: carry it into the current generation.
		c.storeLocked(key, size)
	}
	return size, ok
}

func (c *objectSizeCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.current) + len(c.previous)
}
