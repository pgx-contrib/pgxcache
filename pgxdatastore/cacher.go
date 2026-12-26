// Package pgxdatastore provides a Google Cloud Datastore [pgxcache.QueryCacher] backend.
package pgxdatastore

import (
	"context"
	"errors"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/pgx-contrib/pgxcache"
	"google.golang.org/api/iterator"
)

// Query represents a record in a Datastore kind.
type Query struct {
	ID       string    `datastore:"-"`
	Data     []byte    `datastore:"query_data"`
	ExpireAt time.Time `datastore:"query_expire_at"`
}

var _ pgxcache.QueryCacher = (*QueryCacher)(nil)

// QueryCacher implements [pgxcache.QueryCacher] backed by Google Datastore.
type QueryCacher struct {
	// Client is the Datastore client.
	Client *datastore.Client
	// Kind is the name of the kind in Datastore.
	Kind        string
	closeClient bool
}

// New creates a new [QueryCacher] configured with opts.
func New(client *datastore.Client, kind string, opts ...Option) *QueryCacher {
	cfg := newCacherConfig(opts...)
	return &QueryCacher{
		Client:      client,
		Kind:        kind,
		closeClient: cfg.closeClient,
	}
}

// Get gets a cache item from Google Datastore. Returns the cached item,
// or (nil, nil) if the key does not exist or has expired.
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxdatastore: datastore client is nil")
	}
	if r.Kind == "" {
		return nil, errors.New("pgxdatastore: datastore kind is empty")
	}
	if key == nil {
		return nil, errors.New("pgxdatastore: query key is nil")
	}

	row := &Query{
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
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdatastore: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxdatastore: datastore kind is empty")
	}
	if key == nil {
		return errors.New("pgxdatastore: query key is nil")
	}
	if item == nil {
		return errors.New("pgxdatastore: query item is nil")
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
	name := datastore.NameKey(r.Kind, row.ID, nil)
	_, err = r.Client.Put(ctx, name, row)
	return err
}

// Delete removes a single cached item from Google Datastore.
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdatastore: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxdatastore: datastore kind is empty")
	}
	if key == nil {
		return errors.New("pgxdatastore: query key is nil")
	}

	name := datastore.NameKey(r.Kind, key.String(), nil)
	err := r.Client.Delete(ctx, name)
	if errors.Is(err, datastore.ErrNoSuchEntity) {
		return nil
	}
	return err
}

// Close closes the underlying Datastore client if [WithCloseClient](true) was set.
func (r *QueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all entities of the configured Datastore kind.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdatastore: datastore client is nil")
	}
	if r.Kind == "" {
		return errors.New("pgxdatastore: datastore kind is empty")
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
