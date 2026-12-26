package pgxredis

// Option configures a [QueryCacher].
type Option func(*config)

type config struct {
	prefix      string
	scanCount   int64
	closeClient bool
}

var defaultConfig = newConfig()

func newConfig(opts ...Option) *config {
	cfg := &config{
		scanCount: 100,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithPrefix sets the Redis key prefix used by [QueryCacher].
func WithPrefix(prefix string) Option {
	return func(c *config) {
		c.prefix = prefix
	}
}

// WithScanCount sets the COUNT hint passed to Redis SCAN during [QueryCacher.Reset]
// (default 100). Non-positive values are ignored.
func WithScanCount(count int64) Option {
	return func(c *config) {
		if count > 0 {
			c.scanCount = count
		}
	}
}

// WithCloseClient controls whether [QueryCacher.Close] closes the underlying
// [redis.UniversalClient]. Disabled by default so caller-owned shared clients
// are not closed unexpectedly.
func WithCloseClient(enabled bool) Option {
	return func(c *config) {
		c.closeClient = enabled
	}
}
