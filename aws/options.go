package aws

import awsconfig "github.com/aws/aws-sdk-go-v2/config"

// Option configures an AWS [pgxcache.QueryCacher] implementation.
type Option func(*cacherConfig)

type cacherConfig struct {
	awsOptions []func(*awsconfig.LoadOptions) error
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

// WithAWSOptions appends AWS SDK v2 [awsconfig.LoadOptions] modifiers used when
// a cacher constructor loads the default AWS configuration.
func WithAWSOptions(opts ...func(*awsconfig.LoadOptions) error) Option {
	return func(c *cacherConfig) {
		for _, opt := range opts {
			if opt != nil {
				c.awsOptions = append(c.awsOptions, opt)
			}
		}
	}
}
