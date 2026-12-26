package gcp

// Option configures a GCP [pgxcache.QueryCacher] implementation.
type Option func(*cacherConfig)

type cacherConfig struct {
	closeClient bool
}

func newCacherConfig(opts ...Option) *cacherConfig {
	cfg := &cacherConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithCloseClient controls whether Close closes the underlying GCP SDK client.
// Defaults to false so caller-owned clients are not closed unexpectedly.
func WithCloseClient(close bool) Option {
	return func(c *cacherConfig) {
		c.closeClient = close
	}
}
