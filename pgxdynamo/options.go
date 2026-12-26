package pgxdynamo

import "github.com/aws/aws-sdk-go-v2/config"

// Option configures a [QueryCacher].
type Option func(*cacherConfig)

type cacherConfig struct {
	awsOptions []func(*config.LoadOptions) error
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

// WithAWSOptions appends AWS SDK v2 [config.LoadOptions] modifiers used when
// [New] loads the default AWS configuration.
func WithAWSOptions(opts ...func(*config.LoadOptions) error) Option {
	return func(c *cacherConfig) {
		for _, opt := range opts {
			if opt != nil {
				c.awsOptions = append(c.awsOptions, opt)
			}
		}
	}
}
