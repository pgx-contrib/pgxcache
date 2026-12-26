package pgxcache

import (
	"context"
	"fmt"
	"time"

	"github.com/dgraph-io/ristretto/v2"
)

var _ QueryCacher = (*MemoryQueryCacher)(nil)

// MemoryQueryCacher is an in-memory [QueryCacher] backed by ristretto.
type MemoryQueryCacher struct {
	cache *ristretto.Cache[string, []byte]
}

// NewMemoryQueryCacher creates a new [MemoryQueryCacher] configured with opts.
func NewMemoryQueryCacher(opts ...MemoryOption) (*MemoryQueryCacher, error) {
	cfg := newMemoryConfig(opts...)
	cache, err := ristretto.NewCache(&ristretto.Config[string, []byte]{
		MaxCost:     cfg.maxCost,
		NumCounters: cfg.numCounters,
		BufferItems: cfg.bufferItems,
	})
	if err != nil {
		return nil, fmt.Errorf("pgxcache: failed to initialize memory cache: %w", err)
	}

	return &MemoryQueryCacher{
		cache: cache,
	}, nil
}

// Get implements [QueryCacher].
func (x *MemoryQueryCacher) Get(_ context.Context, key *QueryKey) (*QueryItem, error) {
	if x == nil || x.cache == nil || key == nil {
		return nil, nil
	}

	data, ok := x.cache.Get(key.String())
	if !ok {
		return nil, nil
	}

	item := &QueryItem{}
	if err := item.UnmarshalBinary(data); err != nil {
		return nil, err
	}

	return item, nil
}

// Set implements [QueryCacher].
func (x *MemoryQueryCacher) Set(_ context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error {
	if x == nil || x.cache == nil || key == nil || item == nil {
		return nil
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	// using serialized byte length as cost
	if ok := x.cache.SetWithTTL(key.String(), data, int64(len(data)), lifetime); !ok {
		return fmt.Errorf("pgxcache: unable to set item for key %s", key.String())
	}

	return nil
}

// Delete implements [QueryCacher].
func (x *MemoryQueryCacher) Delete(_ context.Context, key *QueryKey) error {
	if x == nil || x.cache == nil || key == nil {
		return nil
	}
	x.cache.Del(key.String())
	return nil
}

// Reset implements [QueryCacher].
func (x *MemoryQueryCacher) Reset(_ context.Context) error {
	if x == nil || x.cache == nil {
		return nil
	}
	x.cache.Clear()
	return nil
}

// Close implements [QueryCacher] and releases resources held by ristretto.
func (x *MemoryQueryCacher) Close() error {
	if x == nil || x.cache == nil {
		return nil
	}
	x.cache.Close()
	return nil
}
