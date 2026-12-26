package pgxredis_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/pgxredis"
	"github.com/redis/go-redis/v9"
)

type stubRedisClient struct {
	redis.UniversalClient

	mu           sync.Mutex
	data         map[string][]byte
	ttls         map[string]time.Duration
	scanPatterns []string
	unlinkCalls  [][]string
	getErr       error
	setErr       error
	scanErr      error
	unlinkErr    error
	closed       bool
}

func newStubRedisClient() *stubRedisClient {
	return &stubRedisClient{
		data: make(map[string][]byte),
		ttls: make(map[string]time.Duration),
	}
}

func (s *stubRedisClient) Get(ctx context.Context, key string) *redis.StringCmd {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.getErr != nil {
		return redis.NewStringResult("", s.getErr)
	}
	val, ok := s.data[key]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(string(val), nil)
}

func (s *stubRedisClient) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.setErr != nil {
		return redis.NewStatusResult("", s.setErr)
	}
	switch v := value.(type) {
	case []byte:
		cp := make([]byte, len(v))
		copy(cp, v)
		s.data[key] = cp
	case string:
		s.data[key] = []byte(v)
	}
	s.ttls[key] = expiration
	return redis.NewStatusResult("OK", nil)
}

func (s *stubRedisClient) Scan(ctx context.Context, cursor uint64, match string, count int64) *redis.ScanCmd {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.scanPatterns = append(s.scanPatterns, match)
	if s.scanErr != nil {
		return redis.NewScanCmdResult(nil, 0, s.scanErr)
	}
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	return redis.NewScanCmdResult(keys, 0, nil)
}

func (s *stubRedisClient) Unlink(ctx context.Context, keys ...string) *redis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unlinkErr != nil {
		return redis.NewIntResult(0, s.unlinkErr)
	}
	cp := append([]string(nil), keys...)
	s.unlinkCalls = append(s.unlinkCalls, cp)
	for _, k := range keys {
		delete(s.data, k)
	}
	return redis.NewIntResult(int64(len(keys)), nil)
}

func (s *stubRedisClient) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

var _ = Describe("QueryCacher unit tests", func() {
	var (
		ctx    context.Context
		stub   *stubRedisClient
		cacher *pgxredis.QueryCacher
	)

	BeforeEach(func() {
		ctx = context.Background()
		stub = newStubRedisClient()
		cacher = pgxredis.New(stub,
			pgxredis.WithPrefix("app:"),
			pgxredis.WithScanCount(50),
			nil,
		)
	})

	It("handles nil receiver and nil client safely", func() {
		var nilCacher *pgxredis.QueryCacher
		_, err := nilCacher.Get(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"})
		Expect(err).To(HaveOccurred())
		Expect(nilCacher.Set(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"}, &pgxcache.QueryItem{}, time.Minute)).To(HaveOccurred())
		Expect(nilCacher.Reset(ctx)).To(HaveOccurred())
		Expect(nilCacher.Close()).To(Succeed())

		empty := &pgxredis.QueryCacher{}
		_, err = empty.Get(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"})
		Expect(err).To(HaveOccurred())
		Expect(empty.Close()).To(Succeed())
	})

	It("handles nil key and nil item gracefully", func() {
		item, err := cacher.Get(ctx, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(item).To(BeNil())

		Expect(cacher.Set(ctx, nil, &pgxcache.QueryItem{}, time.Minute)).To(Succeed())
		Expect(cacher.Set(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"}, nil, time.Minute)).To(Succeed())
	})

	It("roundtrips Set and Get with TTL", func() {
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		want := &pgxcache.QueryItem{CommandTag: "SELECT 1"}

		Expect(cacher.Set(ctx, key, want, 45*time.Second)).To(Succeed())
		Expect(stub.ttls["app:"+key.String()]).To(Equal(45 * time.Second))

		got, err := cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).NotTo(BeNil())
		Expect(got.CommandTag).To(Equal("SELECT 1"))
	})

	It("treats wrapped redis.Nil as a cache miss", func() {
		stub.getErr = fmt.Errorf("wrapped: %w", redis.Nil)
		got, err := cacher.Get(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())
	})

	It("propagates non-Nil Get errors", func() {
		stub.getErr = errors.New("connection refused")
		_, err := cacher.Get(ctx, &pgxcache.QueryKey{SQL: "SELECT 1"})
		Expect(err).To(MatchError("connection refused"))
	})

	It("Delete unlinks a single key", func() {
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())

		Expect(cacher.Delete(ctx, key)).To(Succeed())
		Expect(stub.unlinkCalls).To(HaveLen(1))
		Expect(stub.unlinkCalls[0]).To(Equal([]string{"app:" + key.String()}))

		got, err := cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())
	})

	It("Reset escapes glob metacharacters and uses Unlink", func() {
		cacher = pgxredis.New(stub, pgxredis.WithPrefix(`app[1]*?\:`))
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())

		Expect(cacher.Reset(ctx)).To(Succeed())
		Expect(stub.scanPatterns).To(Equal([]string{`app\[1\]\*\?\\:*`}))
		Expect(stub.unlinkCalls).To(HaveLen(1))
		Expect(stub.data).To(BeEmpty())
	})

	It("Close does not close caller-owned client by default", func() {
		Expect(cacher.Close()).To(Succeed())
		Expect(stub.closed).To(BeFalse())
	})

	It("Close closes underlying client when WithCloseClient(true) is set", func() {
		owned := pgxredis.New(stub, pgxredis.WithCloseClient(true))
		Expect(owned.Close()).To(Succeed())
		Expect(stub.closed).To(BeTrue())
	})
})

var _ = Describe("QueryCacher", func() {
	var (
		ctx    context.Context
		cacher *pgxredis.QueryCacher
	)

	BeforeEach(func() {
		if os.Getenv("REDIS_URL") == "" {
			Skip("REDIS_URL not set")
		}

		opts, err := redis.ParseURL(os.Getenv("REDIS_URL"))
		Expect(err).NotTo(HaveOccurred())

		ctx = context.Background()
		cacher = pgxredis.New(
			redis.NewClient(opts),
			pgxredis.WithPrefix("test_pgxredis:"),
			pgxredis.WithCloseClient(true),
		)
		Expect(cacher.Reset(ctx)).To(Succeed())
	})

	AfterEach(func() {
		if cacher != nil {
			_ = cacher.Close()
		}
	})

	Describe("Get", func() {
		It("returns nil, nil on cache miss", func() {
			key := &pgxcache.QueryKey{SQL: "SELECT 1"}
			item, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(item).To(BeNil())
		})

		It("returns item after Set", func() {
			key := &pgxcache.QueryKey{SQL: "SELECT 2"}
			original := &pgxcache.QueryItem{CommandTag: "SELECT 1"}
			Expect(cacher.Set(ctx, key, original, time.Minute)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal(original.CommandTag))
		})

		It("returns nil after TTL expires", func() {
			key := &pgxcache.QueryKey{SQL: "SELECT 3"}
			item := &pgxcache.QueryItem{CommandTag: "SELECT 1"}
			Expect(cacher.Set(ctx, key, item, 50*time.Millisecond)).To(Succeed())

			time.Sleep(150 * time.Millisecond)

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})
	})

	Describe("Set", func() {
		It("stores multiple items under different keys", func() {
			key1 := &pgxcache.QueryKey{SQL: "SELECT 1"}
			key2 := &pgxcache.QueryKey{SQL: "SELECT 2"}
			item1 := &pgxcache.QueryItem{CommandTag: "SELECT 1"}
			item2 := &pgxcache.QueryItem{CommandTag: "SELECT 2"}

			Expect(cacher.Set(ctx, key1, item1, time.Minute)).To(Succeed())
			Expect(cacher.Set(ctx, key2, item2, time.Minute)).To(Succeed())

			got1, err := cacher.Get(ctx, key1)
			Expect(err).NotTo(HaveOccurred())
			Expect(got1).NotTo(BeNil())
			Expect(got1.CommandTag).To(Equal(item1.CommandTag))

			got2, err := cacher.Get(ctx, key2)
			Expect(err).NotTo(HaveOccurred())
			Expect(got2).NotTo(BeNil())
			Expect(got2.CommandTag).To(Equal(item2.CommandTag))
		})
	})

	Describe("Reset", func() {
		It("clears all items with matching prefix", func() {
			key1 := &pgxcache.QueryKey{SQL: "SELECT 1"}
			key2 := &pgxcache.QueryKey{SQL: "SELECT 2"}
			Expect(cacher.Set(ctx, key1, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
			Expect(cacher.Set(ctx, key2, &pgxcache.QueryItem{CommandTag: "SELECT 2"}, time.Minute)).To(Succeed())

			Expect(cacher.Reset(ctx)).To(Succeed())

			got1, err := cacher.Get(ctx, key1)
			Expect(err).NotTo(HaveOccurred())
			Expect(got1).To(BeNil())

			got2, err := cacher.Get(ctx, key2)
			Expect(err).NotTo(HaveOccurred())
			Expect(got2).To(BeNil())
		})

		It("does not affect keys with a different prefix", func() {
			opts, err := redis.ParseURL(os.Getenv("REDIS_URL"))
			Expect(err).NotTo(HaveOccurred())

			other := pgxredis.New(
				redis.NewClient(opts),
				pgxredis.WithPrefix("other_pgxredis:"),
				pgxredis.WithCloseClient(true),
			)
			defer other.Close()

			key := &pgxcache.QueryKey{SQL: "SELECT 1"}
			item := &pgxcache.QueryItem{CommandTag: "SELECT 1"}
			Expect(other.Set(ctx, key, item, time.Minute)).To(Succeed())

			Expect(cacher.Reset(ctx)).To(Succeed())

			got, err := other.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
		})
	})
})
