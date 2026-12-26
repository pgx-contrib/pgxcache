package pgxcache

import (
	"context"
	"fmt"
	"time"

	"github.com/dgraph-io/ristretto/v2"
)

var _ QueryCacher = (*MemoryQueryCacher)(nil)

// MemoryQueryCacher is a simple in-memory cache implementation.
type MemoryQueryCacher struct {
	cache *ristretto.Cache[string, []byte]
}

// NewMemoryQueryCacher creates a new MemoryQueryCacher.
func NewMemoryQueryCacher() *MemoryQueryCacher {
	cache, err := ristretto.NewCache(&ristretto.Config[string, []byte]{
		MaxCost:     1 << 30,
		NumCounters: 1e7,
		BufferItems: 64,
	})
	if err != nil {
		panic(fmt.Errorf("pgxcache: failed to initialize memory cache: %w", err))
	}

	return &MemoryQueryCacher{
		cache: cache,
	}
}

// Get implements QueryCacher.
func (x *MemoryQueryCacher) Get(_ context.Context, key *QueryKey) (*QueryItem, error) {
	if x == nil || x.cache == nil || key == nil {
		return nil, nil
	}

	// get the data from the cache
	data, ok := x.cache.Get(key.String())
	if !ok {
		return nil, nil
	}

	item := &QueryItem{}
	// unmarshal the data into the item
	if err := item.UnmarshalText(data); err != nil {
		return nil, err
	}

	return item, nil
}

// Set implements QueryCacher.
func (x *MemoryQueryCacher) Set(_ context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error {
	if x == nil || x.cache == nil || key == nil || item == nil {
		return nil
	}

	// marshal the item into bytes
	data, err := item.MarshalText()
	if err != nil {
		return err
	}

	// using serialized byte length as cost
	if ok := x.cache.SetWithTTL(key.String(), data, int64(len(data)), lifetime); !ok {
		return fmt.Errorf("unable to set the item for key: %v", key.String())
	}

	return nil
}

// Reset resets the cache.
func (x *MemoryQueryCacher) Reset(_ context.Context) error {
	if x == nil || x.cache == nil {
		return nil
	}
	x.cache.Clear()
	return nil
}

// Close releases resources held by the underlying ristretto cache.
func (x *MemoryQueryCacher) Close() {
	if x == nil || x.cache == nil {
		return
	}
	x.cache.Close()
}
