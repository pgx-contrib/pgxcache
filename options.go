package pgxcache

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// Option configures a [Querier].
type Option func(*config)

type config struct {
	cacher  QueryCacher
	options *QueryOptions
	typeMap *pgtype.Map
	onError func(ctx context.Context, err error)
	filters []Filter
}

var defaultConfig = newConfig()

func newConfig(opts ...Option) *config {
	cfg := &config{}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

func (c *config) ensureOptions() *QueryOptions {
	if c.options == nil {
		c.options = &QueryOptions{}
	}
	return c.options
}

func (c *config) registry() *pgtype.Map {
	if c.typeMap != nil {
		return c.typeMap
	}
	return pgtype.NewMap()
}

func (c *config) handleError(ctx context.Context, err error) {
	if err != nil && c.onError != nil {
		c.onError(ctx, err)
	}
}

// WithCacher sets the [QueryCacher] backend used by the [Querier].
func WithCacher(cacher QueryCacher) Option {
	return func(c *config) {
		c.cacher = cacher
	}
}

// WithOptions sets the default [QueryOptions] applied when a query has no
// inline SQL cache annotations. Passing nil clears the default options.
func WithOptions(opts *QueryOptions) Option {
	var cloned *QueryOptions
	if opts != nil {
		cp := *opts
		cloned = &cp
	}
	return func(c *config) {
		if cloned == nil {
			c.options = nil
			return
		}
		cp := *cloned
		c.options = &cp
	}
}

// WithMaxLifetime sets the default maximum cache lifetime for queries without
// inline annotations.
func WithMaxLifetime(d time.Duration) Option {
	return func(c *config) {
		c.ensureOptions().MaxLifetime = d
	}
}

// WithMinRows sets the default minimum row count required to cache a result.
func WithMinRows(n int) Option {
	return func(c *config) {
		c.ensureOptions().MinRows = n
	}
}

// WithMaxRows sets the default maximum row count allowed to cache a result.
func WithMaxRows(n int) Option {
	return func(c *config) {
		c.ensureOptions().MaxRows = n
	}
}

// WithTypeMap sets the [*pgtype.Map] used to decode cached rows. When nil or
// unset, a fresh [pgtype.NewMap] is used.
func WithTypeMap(m *pgtype.Map) Option {
	return func(c *config) {
		c.typeMap = m
	}
}

// WithErrorHandler registers a callback invoked when a best-effort cache write
// fails. Passing nil disables error reporting.
func WithErrorHandler(fn func(ctx context.Context, err error)) Option {
	return func(c *config) {
		c.onError = fn
	}
}

// MemoryOption configures a [MemoryQueryCacher].
type MemoryOption func(*memoryConfig)

type memoryConfig struct {
	maxCost     int64
	numCounters int64
	bufferItems int64
}

func newMemoryConfig(opts ...MemoryOption) *memoryConfig {
	cfg := &memoryConfig{
		maxCost:     1 << 30,
		numCounters: 1e7,
		bufferItems: 64,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithMemoryMaxCost sets the maximum byte cost for [MemoryQueryCacher]
// (default 1 GiB). Non-positive values are ignored.
func WithMemoryMaxCost(maxCost int64) MemoryOption {
	return func(c *memoryConfig) {
		if maxCost > 0 {
			c.maxCost = maxCost
		}
	}
}

// WithMemoryNumCounters sets the number of keys to track frequency for in
// [MemoryQueryCacher] (default 1e7). Non-positive values are ignored.
func WithMemoryNumCounters(numCounters int64) MemoryOption {
	return func(c *memoryConfig) {
		if numCounters > 0 {
			c.numCounters = numCounters
		}
	}
}

// WithMemoryBufferItems sets the number of keys per Get buffer in
// [MemoryQueryCacher] (default 64). Non-positive values are ignored.
func WithMemoryBufferItems(bufferItems int64) MemoryOption {
	return func(c *memoryConfig) {
		if bufferItems > 0 {
			c.bufferItems = bufferItems
		}
	}
}
