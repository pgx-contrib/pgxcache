// Package redis provides a Redis [pgxcache.QueryCacher] backend powered by
// [github.com/redis/go-redis/v9].
package redis

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/pgx-contrib/pgxcache"
	goredis "github.com/redis/go-redis/v9"
)

var (
	_ pgxcache.QueryCacher = (*QueryCacher)(nil)

	errNilClient = errors.New("pgxcache/redis: nil redis client")
)

var globEscaper = strings.NewReplacer(
	`\`, `\\`,
	`*`, `\*`,
	`?`, `\?`,
	`[`, `\[`,
	`]`, `\]`,
)

// QueryCacher implements [pgxcache.QueryCacher] backed by Redis via go-redis.
type QueryCacher struct {
	client goredis.UniversalClient
	config *config
}

// New creates a new [QueryCacher] using client and configured with opts.
func New(client goredis.UniversalClient, opts ...Option) *QueryCacher {
	return &QueryCacher{
		client: client,
		config: newConfig(opts...),
	}
}

func (r *QueryCacher) cfg() *config {
	if r != nil && r.config != nil {
		return r.config
	}
	return defaultConfig
}

// Get retrieves a cached item from Redis. Returns (nil, nil) on a cache miss.
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.client == nil {
		return nil, errNilClient
	}
	if key == nil {
		return nil, nil
	}

	data, err := r.client.Get(ctx, r.key(key)).Bytes()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, nil
		}
		return nil, err
	}

	item := &pgxcache.QueryItem{}
	if err := item.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return item, nil
}

// Set stores item in Redis under key with the provided TTL duration.
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, lifetime time.Duration) error {
	if r == nil || r.client == nil {
		return errNilClient
	}
	if key == nil || item == nil {
		return nil
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	return r.client.Set(ctx, r.key(key), data, lifetime).Err()
}

// Delete removes a single cached entry from Redis using UNLINK.
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.client == nil {
		return errNilClient
	}
	if key == nil {
		return nil
	}
	return r.client.Unlink(ctx, r.key(key)).Err()
}

// Reset removes all keys matching the configured prefix using SCAN + UNLINK.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.client == nil {
		return errNilClient
	}

	cfg := r.cfg()
	pattern := globEscaper.Replace(cfg.prefix) + "*"

	if cluster, ok := r.client.(*goredis.ClusterClient); ok {
		return cluster.ForEachMaster(ctx, func(ctx context.Context, client *goredis.Client) error {
			return unlinkByPattern(ctx, client, pattern, cfg.scanCount)
		})
	}

	return unlinkByPattern(ctx, r.client, pattern, cfg.scanCount)
}

func unlinkByPattern(ctx context.Context, client goredis.Cmdable, pattern string, count int64) error {
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, pattern, count).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := client.Unlink(ctx, keys...).Err(); err != nil {
				return err
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return nil
}

// Close implements [pgxcache.QueryCacher]. When [WithCloseClient] is enabled,
// Close closes the underlying Redis client; otherwise it is a no-op.
func (r *QueryCacher) Close() error {
	if r == nil || r.client == nil || !r.cfg().closeClient {
		return nil
	}
	return r.client.Close()
}

func (r *QueryCacher) key(key *pgxcache.QueryKey) string {
	return r.cfg().prefix + key.String()
}
