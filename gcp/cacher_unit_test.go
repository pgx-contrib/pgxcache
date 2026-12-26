package gcp_test

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/datastore"
	"cloud.google.com/go/datastore/apiv1/datastorepb"
	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"cloud.google.com/go/storage"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/gcp"
	"google.golang.org/api/option"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ─── Fake Firestore gRPC Server ──────────────────────────────────────────────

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

// ─── Fake Datastore gRPC Server ──────────────────────────────────────────────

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

// ─── Fake GCS HTTP Server ────────────────────────────────────────────────────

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

		// Object or bucket list endpoint: /storage/v1/b/{bucket}/o[/{object}]
		const prefix = "/storage/v1/b/queries/o"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)

		// List objects: GET /storage/v1/b/queries/o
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

// ─── Unit Tests ──────────────────────────────────────────────────────────────

var _ = Describe("GCP Cachers Unit (In-Process Fakes)", func() {
	It("exercises FirestoreQueryCacher Set, Get, expired, Delete, Reset, and Close", func() {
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

		cacher := gcp.NewFirestoreQueryCacher(client, "queries", gcp.WithCloseClient(true))
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		expiredKey := &pgxcache.QueryKey{SQL: "SELECT 2"}

		// Miss
		got, err := cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Set & Get hit
		Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).NotTo(BeNil())
		Expect(got.CommandTag).To(Equal("SELECT 1"))

		// Expired item returns nil
		Expect(cacher.Set(ctx, expiredKey, &pgxcache.QueryItem{CommandTag: "SELECT 2"}, -time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, expiredKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Delete existing and missing
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())

		// Reset clears remaining items
		Expect(cacher.Reset(ctx)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Close closes client when WithCloseClient(true)
		Expect(cacher.Close()).To(Succeed())
	})

	It("exercises DatastoreQueryCacher Set, Get, expired, Delete, Reset, and Close", func() {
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

		cacher := gcp.NewDatastoreQueryCacher(client, "queries", gcp.WithCloseClient(true))
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		expiredKey := &pgxcache.QueryKey{SQL: "SELECT 2"}

		// Miss
		got, err := cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Set & Get hit
		Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).NotTo(BeNil())
		Expect(got.CommandTag).To(Equal("SELECT 1"))

		// Expired item returns nil
		Expect(cacher.Set(ctx, expiredKey, &pgxcache.QueryItem{CommandTag: "SELECT 2"}, -time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, expiredKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Delete existing and missing
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())

		// Reset clears remaining items
		Expect(cacher.Reset(ctx)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Close closes client when WithCloseClient(true)
		Expect(cacher.Close()).To(Succeed())
	})

	It("exercises StorageQueryCacher Set, Get, expired, Delete, Reset, and Close", func() {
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

		cacher := gcp.NewStorageQueryCacher(client, "queries", gcp.WithCloseClient(true))
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		expiredKey := &pgxcache.QueryKey{SQL: "SELECT 2"}

		// Miss
		got, err := cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Set & Get hit
		Expect(cacher.Set(ctx, key, &pgxcache.QueryItem{CommandTag: "SELECT 1"}, time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).NotTo(BeNil())
		Expect(got.CommandTag).To(Equal("SELECT 1"))

		// Expired item returns nil
		Expect(cacher.Set(ctx, expiredKey, &pgxcache.QueryItem{CommandTag: "SELECT 2"}, -time.Minute)).To(Succeed())
		got, err = cacher.Get(ctx, expiredKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Delete existing and missing
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())
		Expect(cacher.Delete(ctx, expiredKey)).To(Succeed())

		// Reset clears remaining items
		Expect(cacher.Reset(ctx)).To(Succeed())
		got, err = cacher.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeNil())

		// Close closes client when WithCloseClient(true)
		Expect(cacher.Close()).To(Succeed())
	})
})
