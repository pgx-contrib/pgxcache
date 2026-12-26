// Package pgxfirestore provides a Google Cloud Firestore [pgxcache.QueryCacher] backend.
package pgxfirestore

import (
	"context"
	"errors"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/pgx-contrib/pgxcache"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Query represents a record in a Firestore collection.
type Query struct {
	ID       string    `firestore:"-"`
	Data     []byte    `firestore:"query_data"`
	ExpireAt time.Time `firestore:"query_expire_at"`
}

var _ pgxcache.QueryCacher = (*QueryCacher)(nil)

// QueryCacher implements [pgxcache.QueryCacher] backed by Google Firestore.
type QueryCacher struct {
	// Client is the Firestore client.
	Client *firestore.Client
	// Collection is the name of the collection in Firestore.
	Collection  string
	closeClient bool
}

// New creates a new [QueryCacher] configured with opts.
func New(client *firestore.Client, collection string, opts ...Option) *QueryCacher {
	cfg := newCacherConfig(opts...)
	return &QueryCacher{
		Client:      client,
		Collection:  collection,
		closeClient: cfg.closeClient,
	}
}

// Get gets a cache item from Google Firestore. Returns the cached item,
// or (nil, nil) if the key does not exist or has expired.
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxfirestore: firestore client is nil")
	}
	if r.Collection == "" {
		return nil, errors.New("pgxfirestore: firestore collection is empty")
	}
	if key == nil {
		return nil, errors.New("pgxfirestore: query key is nil")
	}

	row := &Query{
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
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxfirestore: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxfirestore: firestore collection is empty")
	}
	if key == nil {
		return errors.New("pgxfirestore: query key is nil")
	}
	if item == nil {
		return errors.New("pgxfirestore: query item is nil")
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	row := &Query{
		ID:       key.String(),
		Data:     data,
		ExpireAt: time.Now().UTC().Add(ttl),
	}

	_, err = r.Client.Collection(r.Collection).Doc(row.ID).Set(ctx, row)
	return err
}

// Delete removes a single cached item from Google Firestore.
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxfirestore: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxfirestore: firestore collection is empty")
	}
	if key == nil {
		return errors.New("pgxfirestore: query key is nil")
	}

	_, err := r.Client.Collection(r.Collection).Doc(key.String()).Delete(ctx)
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// Close closes the underlying Firestore client if [WithCloseClient](true) was set.
func (r *QueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all documents in the configured Firestore collection.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxfirestore: firestore client is nil")
	}
	if r.Collection == "" {
		return errors.New("pgxfirestore: firestore collection is empty")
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
