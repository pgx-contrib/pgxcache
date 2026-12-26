package pgxdatastore_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"cloud.google.com/go/datastore"
	"cloud.google.com/go/datastore/apiv1/datastorepb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/pgxdatastore"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fakeDatastoreServer struct {
	datastorepb.UnimplementedDatastoreServer
	mu       sync.Mutex
	entities map[string]*datastorepb.Entity
}

func entityKeyName(k *datastorepb.Key) string {
	path := k.GetPath()
	if len(path) == 0 {
		return ""
	}
	last := path[len(path)-1]
	return last.GetKind() + "/" + last.GetName()
}

func (d *fakeDatastoreServer) Lookup(_ context.Context, req *datastorepb.LookupRequest) (*datastorepb.LookupResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	resp := &datastorepb.LookupResponse{}
	for _, k := range req.GetKeys() {
		if ent, ok := d.entities[entityKeyName(k)]; ok {
			resp.Found = append(resp.Found, &datastorepb.EntityResult{Entity: ent})
		} else {
			resp.Missing = append(resp.Missing, &datastorepb.EntityResult{
				Entity: &datastorepb.Entity{Key: k},
			})
		}
	}
	return resp, nil
}

func (d *fakeDatastoreServer) Commit(_ context.Context, req *datastorepb.CommitRequest) (*datastorepb.CommitResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	results := make([]*datastorepb.MutationResult, len(req.GetMutations()))
	for i, m := range req.GetMutations() {
		switch op := m.GetOperation().(type) {
		case *datastorepb.Mutation_Upsert:
			d.entities[entityKeyName(op.Upsert.GetKey())] = op.Upsert
		case *datastorepb.Mutation_Insert:
			d.entities[entityKeyName(op.Insert.GetKey())] = op.Insert
		case *datastorepb.Mutation_Update:
			d.entities[entityKeyName(op.Update.GetKey())] = op.Update
		case *datastorepb.Mutation_Delete:
			delete(d.entities, entityKeyName(op.Delete))
		}
		results[i] = &datastorepb.MutationResult{}
	}
	return &datastorepb.CommitResponse{MutationResults: results}, nil
}

func (d *fakeDatastoreServer) RunQuery(_ context.Context, req *datastorepb.RunQueryRequest) (*datastorepb.RunQueryResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var results []*datastorepb.EntityResult
	for _, ent := range d.entities {
		results = append(results, &datastorepb.EntityResult{
			Entity: &datastorepb.Entity{Key: ent.GetKey()},
		})
	}
	return &datastorepb.RunQueryResponse{
		Batch: &datastorepb.QueryResultBatch{
			EntityResultType: datastorepb.EntityResult_KEY_ONLY,
			EntityResults:    results,
			MoreResults:      datastorepb.QueryResultBatch_NO_MORE_RESULTS,
		},
	}, nil
}

var _ = Describe("QueryCacher", func() {
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty kind, or nil key/item", func() {
			var nilCacher *pgxdatastore.QueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &pgxdatastore.QueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noKind := &pgxdatastore.QueryCacher{Client: &datastore.Client{}}
			_, err = noKind.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noKind.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noKind.Reset(ctx)).To(HaveOccurred())

			valid := pgxdatastore.New(&datastore.Client{}, "queries", pgxdatastore.WithCloseClient(false), nil)
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noKind.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	Describe("Unit (In-Process gRPC Fake)", func() {
		It("exercises Set, Get, expired, Delete, Reset, and Close", func() {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			Expect(err).NotTo(HaveOccurred())
			srv := grpc.NewServer()
			datastorepb.RegisterDatastoreServer(srv, &fakeDatastoreServer{entities: make(map[string]*datastorepb.Entity)})
			go func() { _ = srv.Serve(lis) }()
			defer srv.Stop()

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			Expect(err).NotTo(HaveOccurred())

			ctx := context.Background()
			client, err := datastore.NewClient(ctx, "test-project", option.WithGRPCConn(conn))
			Expect(err).NotTo(HaveOccurred())

			cacher := pgxdatastore.New(client, "queries", pgxdatastore.WithCloseClient(true))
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
			client *datastore.Client
			cacher *pgxdatastore.QueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			project := os.Getenv("GOOGLE_PROJECT_ID")
			kind := os.Getenv("PGXGCP_DATASTORE_KIND")
			if project == "" || kind == "" {
				Skip("GOOGLE_PROJECT_ID and PGXGCP_DATASTORE_KIND must be set")
			}

			var err error
			client, err = datastore.NewClient(context.Background(), project)
			Expect(err).NotTo(HaveOccurred())

			cacher = pgxdatastore.New(client, kind)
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
