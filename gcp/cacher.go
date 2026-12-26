// Package gcp provides Google Cloud Firestore, Datastore, and Cloud Storage
// [pgxcache.QueryCacher] backends.
package gcp

import (
	"context"
	"errors"
	"io"
	"time"

	"cloud.google.com/go/datastore"
	"cloud.google.com/go/firestore"
	"cloud.google.com/go/storage"
	"github.com/pgx-contrib/pgxcache"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FirestoreQuery represents a record in a Firestore collection.
type FirestoreQuery struct {
	ID       string    `firestore:"-"`
	Data     []byte    `firestore:"query_data"`
	ExpireAt time.Time `firestore:"query_expire_at"`
}

var _ pgxcache.QueryCacher = (*FirestoreQueryCacher)(nil)

// FirestoreQueryCacher implements [pgxcache.QueryCacher] backed by Google Firestore.
type FirestoreQueryCacher struct {
	// Client is the Firestore client.
	Client *firestore.Client
	// Collection is the name of the collection in Firestore.
	Collection  string
	closeClient bool
}

// NewFirestoreQueryCacher creates a new [FirestoreQueryCacher] configured with opts.
func NewFirestoreQueryCacher(client *firestore.Client, collection string, opts ...Option) *FirestoreQueryCacher {
	cfg := newCacherConfig(opts...)
	return &FirestoreQueryCacher{
		Client:      client,
		Collection:  collection,
		closeClient: cfg.closeClient,
	}
}

// Get gets a cache item from Google Firestore. Returns the cached item,
// or (nil, nil) if the key does not exist or has expired.
func (r *FirestoreQueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxcache/gcp: firestore client is nil")
	}
	if r.Collection == "" {
		return nil, errors.New("pgxcache/gcp: firestore collection is empty")
	}
	if key == nil {
		return nil, errors.New("pgxcache/gcp: query key is nil")
	}

	row := &FirestoreQuery{
		ID: key.String(),
	}
	document, err := r.Client.Collection(r.Collection).Doc(row.ID).Get(ctx)
	switch status.Code(err) {
	case codes.OK:
		if err := document.DataTo(row); err != nil {
			return nil, err
		}

		if row.ExpireAt.Before(time.Now().UTC()) {
			return nil, nil
		}

		item := &pgxcache.QueryItem{}
		if err := item.UnmarshalBinary(row.Data); err != nil {
			return nil, err
		}
		return item, nil
	case codes.NotFound:
		return nil, nil
	default:
		return nil, err
	}
}

// Set sets the given item into Google Firestore with provided TTL duration.
func (r *FirestoreQueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxcache/gcp: firestore collection is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}
	if item == nil {
		return errors.New("pgxcache/gcp: query item is nil")
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	row := &FirestoreQuery{
		ID:       key.String(),
		Data:     data,
		ExpireAt: time.Now().UTC().Add(ttl),
	}

	_, err = r.Client.Collection(r.Collection).Doc(row.ID).Set(ctx, row)
	return err
}

// Delete removes a single cached item from Google Firestore.
func (r *FirestoreQueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxcache/gcp: firestore collection is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}

	_, err := r.Client.Collection(r.Collection).Doc(key.String()).Delete(ctx)
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// Close closes the underlying Firestore client if [WithCloseClient](true) was set.
func (r *FirestoreQueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all documents in the configured Firestore collection.
func (r *FirestoreQueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxcache/gcp: firestore collection is empty")
	}

	it := r.Client.Collection(r.Collection).DocumentRefs(ctx)
	bw := r.Client.BulkWriter(ctx)
	var jobs []*firestore.BulkWriterJob

	for {
		ref, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			bw.End()
			return err
		}

		job, err := bw.Delete(ref)
		if err != nil {
			bw.End()
			return err
		}
		jobs = append(jobs, job)
	}

	bw.End()

	var errs []error
	for _, job := range jobs {
		if _, err := job.Results(); err != nil && status.Code(err) != codes.NotFound {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DatastoreQuery represents a record in a Datastore kind.
type DatastoreQuery struct {
	ID       string    `datastore:"-"`
	Data     []byte    `datastore:"query_data"`
	ExpireAt time.Time `datastore:"query_expire_at"`
}

var _ pgxcache.QueryCacher = (*DatastoreQueryCacher)(nil)

// DatastoreQueryCacher implements [pgxcache.QueryCacher] backed by Google Datastore.
type DatastoreQueryCacher struct {
	// Client is the Datastore client.
	Client *datastore.Client
	// Kind is the name of the kind in Datastore.
	Kind        string
	closeClient bool
}

// NewDatastoreQueryCacher creates a new [DatastoreQueryCacher] configured with opts.
func NewDatastoreQueryCacher(client *datastore.Client, kind string, opts ...Option) *DatastoreQueryCacher {
	cfg := newCacherConfig(opts...)
	return &DatastoreQueryCacher{
		Client:      client,
		Kind:        kind,
		closeClient: cfg.closeClient,
	}
}

// Get gets a cache item from Google Datastore. Returns the cached item,
// or (nil, nil) if the key does not exist or has expired.
func (r *DatastoreQueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxcache/gcp: datastore client is nil")
	}
	if r.Kind == "" {
		return nil, errors.New("pgxcache/gcp: datastore kind is empty")
	}
	if key == nil {
		return nil, errors.New("pgxcache/gcp: query key is nil")
	}

	row := &DatastoreQuery{
		ID: key.String(),
	}
	name := datastore.NameKey(r.Kind, row.ID, nil)
	err := r.Client.Get(ctx, name, row)
	switch {
	case err == nil:
		if row.ExpireAt.Before(time.Now().UTC()) {
			return nil, nil
		}

		item := &pgxcache.QueryItem{}
		if err := item.UnmarshalBinary(row.Data); err != nil {
			return nil, err
		}
		return item, nil
	case errors.Is(err, datastore.ErrNoSuchEntity):
		return nil, nil
	default:
		return nil, err
	}
}

// Set sets the given item into Google Datastore with provided TTL duration.
func (r *DatastoreQueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxcache/gcp: datastore kind is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}
	if item == nil {
		return errors.New("pgxcache/gcp: query item is nil")
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	row := &DatastoreQuery{
		ID:       key.String(),
		Data:     data,
		ExpireAt: time.Now().UTC().Add(ttl),
	}
	name := datastore.NameKey(r.Kind, row.ID, nil)
	_, err = r.Client.Put(ctx, name, row)
	return err
}

// Delete removes a single cached item from Google Datastore.
func (r *DatastoreQueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxcache/gcp: datastore kind is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}

	name := datastore.NameKey(r.Kind, key.String(), nil)
	err := r.Client.Delete(ctx, name)
	if errors.Is(err, datastore.ErrNoSuchEntity) {
		return nil
	}
	return err
}

// Close closes the underlying Datastore client if [WithCloseClient](true) was set.
func (r *DatastoreQueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all entities of the configured Datastore kind.
func (r *DatastoreQueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxcache/gcp: datastore kind is empty")
	}

	const maxDeleteBatch = 500

	it := r.Client.Run(ctx, datastore.NewQuery(r.Kind).KeysOnly())
	batch := make([]*datastore.Key, 0, maxDeleteBatch)

	for {
		key, err := it.Next(nil)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return err
		}

		batch = append(batch, key)
		if len(batch) == maxDeleteBatch {
			if err := r.Client.DeleteMulti(ctx, batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}

	if len(batch) > 0 {
		if err := r.Client.DeleteMulti(ctx, batch); err != nil {
			return err
		}
	}

	return nil
}

var _ pgxcache.QueryCacher = (*StorageQueryCacher)(nil)

// StorageQueryCacher implements [pgxcache.QueryCacher] backed by Google Cloud Storage.
type StorageQueryCacher struct {
	// Client is the Cloud Storage client.
	Client *storage.Client
	// Bucket is the name of the Cloud Storage bucket.
	Bucket      string
	closeClient bool
}

// NewStorageQueryCacher creates a new [StorageQueryCacher] configured with opts.
func NewStorageQueryCacher(client *storage.Client, bucket string, opts ...Option) *StorageQueryCacher {
	cfg := newCacherConfig(opts...)
	return &StorageQueryCacher{
		Client:      client,
		Bucket:      bucket,
		closeClient: cfg.closeClient,
	}
}

// Get implements [pgxcache.QueryCacher].
func (r *StorageQueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxcache/gcp: storage client is nil")
	}
	if r.Bucket == "" {
		return nil, errors.New("pgxcache/gcp: storage bucket is empty")
	}
	if key == nil {
		return nil, errors.New("pgxcache/gcp: query key is nil")
	}

	entity := r.Client.Bucket(r.Bucket).Object(key.String())

	// ReaderObjectAttrs does not include CustomTime, so fetch full Attrs and pin
	// the read to the observed Generation to avoid a TOCTOU race.
	attr, err := entity.Attrs(ctx)
	switch {
	case err == nil:
		if attr.CustomTime.Before(time.Now().UTC()) {
			return nil, nil
		}
	case errors.Is(err, storage.ErrObjectNotExist):
		return nil, nil
	default:
		return nil, err
	}

	reader, err := entity.If(storage.Conditions{GenerationMatch: attr.Generation}).NewReader(ctx)
	switch {
	case err == nil:
		defer reader.Close()
		data, err := io.ReadAll(reader)
		if err != nil {
			return nil, err
		}

		item := &pgxcache.QueryItem{}
		if err := item.UnmarshalBinary(data); err != nil {
			return nil, err
		}
		return item, nil
	case errors.Is(err, storage.ErrObjectNotExist):
		return nil, nil
	default:
		return nil, err
	}
}

// Set implements [pgxcache.QueryCacher].
func (r *StorageQueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxcache/gcp: storage bucket is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}
	if item == nil {
		return errors.New("pgxcache/gcp: query item is nil")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	entity := r.Client.Bucket(r.Bucket).Object(key.String())
	writer := entity.NewWriter(ctx)
	writer.CustomTime = time.Now().UTC().Add(ttl)

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	if _, err = writer.Write(data); err != nil {
		return err
	}

	return writer.Close()
}

// Delete removes a single cached item from Google Cloud Storage.
func (r *StorageQueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxcache/gcp: storage bucket is empty")
	}
	if key == nil {
		return errors.New("pgxcache/gcp: query key is nil")
	}

	err := r.Client.Bucket(r.Bucket).Object(key.String()).Delete(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil
	}
	return err
}

// Close closes the underlying Cloud Storage client if [WithCloseClient](true) was set.
func (r *StorageQueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all objects in the configured Cloud Storage bucket.
func (r *StorageQueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxcache/gcp: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxcache/gcp: storage bucket is empty")
	}

	bucket := r.Client.Bucket(r.Bucket)
	it := bucket.Objects(ctx, nil)

	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return err
		}

		if err := bucket.Object(attrs.Name).Delete(ctx); err != nil && !errors.Is(err, storage.ErrObjectNotExist) {
			return err
		}
	}

	return nil
}
