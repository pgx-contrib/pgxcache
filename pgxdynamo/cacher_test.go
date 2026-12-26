package pgxdynamo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
)

func testAWSConfig() aws.Config {
	return aws.Config{
		Region: "us-east-1",
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{
				AccessKeyID:     "test-access-key",
				SecretAccessKey: "test-secret-key",
			}, nil
		}),
	}
}

var _ = Describe("QueryCacher", func() {
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty table, or nil key/item", func() {
			var nilCacher *QueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &QueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noTable := &QueryCacher{Client: dynamodb.NewFromConfig(testAWSConfig())}
			_, err = noTable.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noTable.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noTable.Reset(ctx)).To(HaveOccurred())

			valid := &QueryCacher{Client: dynamodb.NewFromConfig(testAWSConfig()), Table: "queries"}
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noTable.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	Describe("Unit (HTTP stub)", func() {
		It("returns nil on Get when DynamoDB item is expired client-side", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			raw, err := item.MarshalBinary()
			Expect(err).NotTo(HaveOccurred())

			expired := time.Now().UTC().Add(-time.Minute).Unix()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Item": map[string]any{
						"query_id":        map[string]string{"S": "k"},
						"query_data":      map[string]string{"B": base64.StdEncoding.EncodeToString(raw)},
						"query_expire_at": map[string]string{"N": strconv.FormatInt(expired, 10)},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &QueryCacher{Client: client, Table: "queries"}

			got, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})

		It("returns item on Get when DynamoDB item has not expired", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			raw, err := item.MarshalBinary()
			Expect(err).NotTo(HaveOccurred())

			future := time.Now().UTC().Add(time.Minute).Unix()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Item": map[string]any{
						"query_id":        map[string]string{"S": "k"},
						"query_data":      map[string]string{"B": base64.StdEncoding.EncodeToString(raw)},
						"query_expire_at": map[string]string{"N": strconv.FormatInt(future, 10)},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &QueryCacher{Client: client, Table: "queries"}

			got, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("bounds UnprocessedItems retries in Reset and respects context cancellation", func() {
			var batchCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				target := r.Header.Get("X-Amz-Target")
				if strings.HasSuffix(target, ".Scan") {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Items": []map[string]any{
							{"query_id": map[string]string{"S": "k1"}},
						},
					})
					return
				}
				batchCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"UnprocessedItems": map[string]any{
						"queries": []map[string]any{
							{"DeleteRequest": map[string]any{"Key": map[string]any{"query_id": map[string]string{"S": "k1"}}}},
						},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &QueryCacher{Client: client, Table: "queries"}

			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()

			err := cacher.Reset(ctx)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(batchCalls.Load()).To(BeNumerically(">=", 1))
		})

		It("covers New, Set, Delete, Get miss, and Reset happy path", func() {
			c, err := New(
				context.Background(),
				"queries",
				nil,
				WithAWSOptions(
					nil,
					config.WithRegion("us-east-1"),
					config.WithCredentialsProvider(testAWSConfig().Credentials),
				),
			)
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Table).To(Equal("queries"))

			_, err = New(
				context.Background(),
				"queries",
				WithAWSOptions(func(*config.LoadOptions) error { return fmt.Errorf("config load failed") }),
			)
			Expect(err).To(MatchError("config load failed"))

			var putCalled, deleteCalled, batchCalled bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				target := r.Header.Get("X-Amz-Target")
				switch {
				case strings.HasSuffix(target, ".PutItem"):
					putCalled = true
					_ = json.NewEncoder(w).Encode(map[string]any{})
				case strings.HasSuffix(target, ".DeleteItem"):
					deleteCalled = true
					_ = json.NewEncoder(w).Encode(map[string]any{})
				case strings.HasSuffix(target, ".GetItem"):
					_ = json.NewEncoder(w).Encode(map[string]any{})
				case strings.HasSuffix(target, ".Scan"):
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Items": []map[string]any{
							{"query_id": map[string]string{"S": "k1"}},
						},
					})
				case strings.HasSuffix(target, ".BatchWriteItem"):
					batchCalled = true
					_ = json.NewEncoder(w).Encode(map[string]any{})
				}
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &QueryCacher{Client: client, Table: "queries"}
			key := &pgxcache.QueryKey{SQL: "SELECT 1"}

			Expect(cacher.Set(context.Background(), key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
			Expect(putCalled).To(BeTrue())

			got, err := cacher.Get(context.Background(), key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())

			Expect(cacher.Delete(context.Background(), key)).To(Succeed())
			Expect(deleteCalled).To(BeTrue())

			Expect(cacher.Reset(context.Background())).To(Succeed())
			Expect(batchCalled).To(BeTrue())
		})
	})

	Describe("Integration", Ordered, func() {
		var (
			cacher *QueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			table := os.Getenv("PGXAWS_DYNAMODB_TABLE")
			if table == "" {
				Skip("PGXAWS_DYNAMODB_TABLE not set")
			}

			var err error
			cacher, err = New(context.Background(), table)
			Expect(err).NotTo(HaveOccurred())

			ctx = context.Background()
			key = &pgxcache.QueryKey{SQL: "SELECT 1"}
			Expect(cacher.Reset(ctx)).To(Succeed())
		})

		It("returns nil for a missing key", func() {
			item, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(item).To(BeNil())
		})

		It("round-trips an item through Set and Get", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("Reset removes all items so a subsequent Get returns nil", func() {
			Expect(cacher.Reset(ctx)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})
	})
})
