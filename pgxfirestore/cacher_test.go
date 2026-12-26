package pgxfirestore_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/pgxfirestore"
	"google.golang.org/api/option"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeFirestoreServer struct {
	firestorepb.UnimplementedFirestoreServer
	mu   sync.Mutex
	docs map[string]*firestorepb.Document
}

func (f *fakeFirestoreServer) GetDocument(_ context.Context, req *firestorepb.GetDocumentRequest) (*firestorepb.Document, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	doc, ok := f.docs[req.GetName()]
	if !ok {
		return nil, status.Error(codes.NotFound, "not found")
	}
	return doc, nil
}

func (f *fakeFirestoreServer) BatchGetDocuments(req *firestorepb.BatchGetDocumentsRequest, stream firestorepb.Firestore_BatchGetDocumentsServer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := timestamppb.Now()
	for _, name := range req.GetDocuments() {
		if doc, ok := f.docs[name]; ok {
			if err := stream.Send(&firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Found{Found: doc},
				ReadTime: now,
			}); err != nil {
				return err
			}
		} else {
			if err := stream.Send(&firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Missing{Missing: name},
				ReadTime: now,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *fakeFirestoreServer) Commit(_ context.Context, req *firestorepb.CommitRequest) (*firestorepb.CommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := timestamppb.Now()
	results := make([]*firestorepb.WriteResult, len(req.GetWrites()))
	for i, w := range req.GetWrites() {
		switch op := w.GetOperation().(type) {
		case *firestorepb.Write_Update:
			doc := op.Update
			doc.CreateTime = now
			doc.UpdateTime = now
			f.docs[doc.GetName()] = doc
		case *firestorepb.Write_Delete:
			delete(f.docs, op.Delete)
		}
		results[i] = &firestorepb.WriteResult{UpdateTime: now}
	}
	return &firestorepb.CommitResponse{
		CommitTime:   now,
		WriteResults: results,
	}, nil
}

func (f *fakeFirestoreServer) BatchWrite(_ context.Context, req *firestorepb.BatchWriteRequest) (*firestorepb.BatchWriteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := timestamppb.Now()
	results := make([]*firestorepb.WriteResult, len(req.GetWrites()))
	statuses := make([]*statuspb.Status, len(req.GetWrites()))
	for i, w := range req.GetWrites() {
		if del := w.GetDelete(); del != "" {
			delete(f.docs, del)
		}
		results[i] = &firestorepb.WriteResult{UpdateTime: now}
		statuses[i] = &statuspb.Status{Code: int32(codes.OK)}
	}
	return &firestorepb.BatchWriteResponse{
		WriteResults: results,
		Status:       statuses,
	}, nil
}

func (f *fakeFirestoreServer) ListDocuments(_ context.Context, req *firestorepb.ListDocumentsRequest) (*firestorepb.ListDocumentsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix := req.GetParent() + "/" + req.GetCollectionId() + "/"
	var docs []*firestorepb.Document
	for name, doc := range f.docs {
		if strings.HasPrefix(name, prefix) {
			docs = append(docs, doc)
		}
	}
	return &firestorepb.ListDocumentsResponse{Documents: docs}, nil
}

var _ = Describe("QueryCacher", func() {
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty collection, or nil key/item", func() {
			var nilCacher *pgxfirestore.QueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &pgxfirestore.QueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noCollection := &pgxfirestore.QueryCacher{Client: &firestore.Client{}}
			_, err = noCollection.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noCollection.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noCollection.Reset(ctx)).To(HaveOccurred())

			valid := pgxfirestore.New(&firestore.Client{}, "queries", pgxfirestore.WithCloseClient(false), nil)
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noCollection.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	Describe("Unit (In-Process gRPC Fake)", func() {
		It("exercises Set, Get, expired, Delete, Reset, and Close", func() {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			Expect(err).NotTo(HaveOccurred())
			srv := grpc.NewServer()
			firestorepb.RegisterFirestoreServer(srv, &fakeFirestoreServer{docs: make(map[string]*firestorepb.Document)})
			go func() { _ = srv.Serve(lis) }()
			defer srv.Stop()

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			Expect(err).NotTo(HaveOccurred())

			ctx := context.Background()
			client, err := firestore.NewClient(ctx, "test-project", option.WithGRPCConn(conn))
			Expect(err).NotTo(HaveOccurred())

			cacher := pgxfirestore.New(client, "queries", pgxfirestore.WithCloseClient(true))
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
			client *firestore.Client
			cacher *pgxfirestore.QueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			project := os.Getenv("GOOGLE_PROJECT_ID")
			collection := os.Getenv("PGXGCP_FIRESTORE_COLLECTION")
			if project == "" || collection == "" {
				Skip("GOOGLE_PROJECT_ID and PGXGCP_FIRESTORE_COLLECTION must be set")
			}

			var err error
			client, err = firestore.NewClient(context.Background(), project)
			Expect(err).NotTo(HaveOccurred())

			cacher = pgxfirestore.New(client, collection)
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
