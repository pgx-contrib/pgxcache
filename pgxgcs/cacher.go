// Package pgxgcs provides a Google Cloud Storage [pgxcache.QueryCacher] backend.
package pgxgcs

import (
	"context"
	"errors"
	"io"
	"time"

	"cloud.google.com/go/storage"
	"github.com/pgx-contrib/pgxcache"
	"google.golang.org/api/iterator"
)

var _ pgxcache.QueryCacher = (*QueryCacher)(nil)

// QueryCacher implements [pgxcache.QueryCacher] backed by Google Cloud Storage.
type QueryCacher struct {
	// Client is the Cloud Storage client.
	Client *storage.Client
	// Bucket is the name of the Cloud Storage bucket.
	Bucket      string
	closeClient bool
}

// New creates a new [QueryCacher] configured with opts.
func New(client *storage.Client, bucket string, opts ...Option) *QueryCacher {
	cfg := newCacherConfig(opts...)
	return &QueryCacher{
		Client:      client,
		Bucket:      bucket,
		closeClient: cfg.closeClient,
	}
}

// Get implements [pgxcache.QueryCacher].
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxgcs: storage client is nil")
	}
	if r.Bucket == "" {
		return nil, errors.New("pgxgcs: storage bucket is empty")
	}
	if key == nil {
		return nil, errors.New("pgxgcs: query key is nil")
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
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxgcs: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxgcs: storage bucket is empty")
	}
	if key == nil {
		return errors.New("pgxgcs: query key is nil")
	}
	if item == nil {
		return errors.New("pgxgcs: query item is nil")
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
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxgcs: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxgcs: storage bucket is empty")
	}
	if key == nil {
		return errors.New("pgxgcs: query key is nil")
	}

	err := r.Client.Bucket(r.Bucket).Object(key.String()).Delete(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil
	}
	return err
}

// Close closes the underlying Cloud Storage client if [WithCloseClient](true) was set.
func (r *QueryCacher) Close() error {
	if r == nil || r.Client == nil || !r.closeClient {
		return nil
	}
	return r.Client.Close()
}

// Reset deletes all objects in the configured Cloud Storage bucket.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxgcs: storage client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxgcs: storage bucket is empty")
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
