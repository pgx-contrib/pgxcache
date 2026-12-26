package pgxgcs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/pgxgcs"
	"google.golang.org/api/option"
)

type fakeGCSObject struct {
	data       []byte
	customTime time.Time
	generation int64
}

func newFakeGCSServer() *httptest.Server {
	var (
		mu      sync.Mutex
		genSeq  int64
		objects = make(map[string]fakeGCSObject)
	)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		// Upload endpoint: POST /upload/storage/v1/b/{bucket}/o
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/upload/storage/v1/b/") {
			mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
				http.Error(w, "expected multipart upload", http.StatusBadRequest)
				return
			}
			mr := multipart.NewReader(r.Body, params["boundary"])
			var meta struct {
				Name       string    `json:"name"`
				CustomTime time.Time `json:"customTime"`
			}
			var payload []byte
			for partIdx := 0; ; partIdx++ {
				part, err := mr.NextPart()
				if err == io.EOF {
					break
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				b, _ := io.ReadAll(part)
				if partIdx == 0 {
					_ = json.Unmarshal(b, &meta)
				} else {
					payload = b
				}
			}
			genSeq++
			objects[meta.Name] = fakeGCSObject{
				data:       payload,
				customTime: meta.CustomTime,
				generation: genSeq,
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       meta.Name,
				"bucket":     "queries",
				"generation": strconv.FormatInt(genSeq, 10),
				"customTime": meta.CustomTime.Format(time.RFC3339Nano),
			})
			return
		}

		// Direct XML/media download endpoint: GET /{bucket}/{object}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/queries/") {
			name, _ := url.PathUnescape(strings.TrimPrefix(r.URL.Path, "/queries/"))
			obj, ok := objects[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(obj.data)
			return
		}

		const prefix = "/storage/v1/b/queries/o"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)

		if r.Method == http.MethodGet && (rest == "" || rest == "/") {
			items := make([]map[string]any, 0, len(objects))
			for name, obj := range objects {
				items = append(items, map[string]any{
					"name":       name,
					"bucket":     "queries",
					"generation": strconv.FormatInt(obj.generation, 10),
					"customTime": obj.customTime.Format(time.RFC3339Nano),
				})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		name, _ := url.PathUnescape(strings.TrimPrefix(rest, "/"))
		switch r.Method {
		case http.MethodGet:
			obj, ok := objects[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(obj.data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"bucket":     "queries",
				"generation": strconv.FormatInt(obj.generation, 10),
				"customTime": obj.customTime.Format(time.RFC3339Nano),
			})
		case http.MethodDelete:
			if _, ok := objects[name]; !ok {
				http.NotFound(w, r)
				return
			}
			delete(objects, name)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
}

var _ = Describe("QueryCacher", func() {
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty bucket, or nil key/item", func() {
			var nilCacher *pgxgcs.QueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &pgxgcs.QueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noBucket := &pgxgcs.QueryCacher{Client: &storage.Client{}}
			_, err = noBucket.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noBucket.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noBucket.Reset(ctx)).To(HaveOccurred())

			valid := pgxgcs.New(&storage.Client{}, "queries", pgxgcs.WithCloseClient(false), nil)
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noBucket.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	Describe("Unit (HTTP Fake)", func() {
		It("exercises Set, Get, expired, Delete, Reset, and Close", func() {
			srv := newFakeGCSServer()
			defer srv.Close()

			ctx := context.Background()
			client, err := storage.NewClient(
				ctx,
				option.WithEndpoint(srv.URL+"/storage/v1/"),
				option.WithoutAuthentication(),
				option.WithHTTPClient(srv.Client()),
			)
			Expect(err).NotTo(HaveOccurred())

			cacher := pgxgcs.New(client, "queries", pgxgcs.WithCloseClient(true))
			key := &pgxcache.QueryKey{SQL: "SELECT 1"}
			expiredKey := &pgxcache.QueryKey{SQL: "SELECT 2"}

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())

			Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
			got, err = cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT 1"))

			Expect(cacher.Set(ctx, expiredKey, &pgxcache.QueryItem{CommandTag: "SELECT 2"}, -time.Minute)).To(Succeed())
			got, err = cacher.Get(ctx, expiredKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())

			Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())
			Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())

			Expect(cacher.Reset(ctx)).To(Succeed())
			got, err = cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())

			Expect(cacher.Close()).To(Succeed())
		})
	})

	Describe("Integration", Ordered, func() {
		var (
			client *storage.Client
			cacher *pgxgcs.QueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			bucket := os.Getenv("PGXGCP_STORAGE_BUCKET")
			if bucket == "" {
				Skip("PGXGCP_STORAGE_BUCKET must be set")
			}

			var err error
			client, err = storage.NewClient(context.Background())
			Expect(err).NotTo(HaveOccurred())

			cacher = pgxgcs.New(client, bucket)
			ctx = context.Background()
			key = &pgxcache.QueryKey{SQL: fmt.Sprintf("SELECT '%d'", time.Now().UnixNano())}
		})

		AfterAll(func() {
			if client != nil {
				_ = client.Close()
			}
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

		It("returns nil for an expired item", func() {
			expiredKey := &pgxcache.QueryKey{SQL: fmt.Sprintf("SELECT 'expired-%d'", time.Now().UnixNano())}
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			Expect(cacher.Set(ctx, expiredKey, item, -time.Second)).To(Succeed())

			got, err := cacher.Get(ctx, expiredKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})

		It("Reset returns nil", func() {
			Expect(cacher.Reset(ctx)).To(Succeed())
		})
	})
})
