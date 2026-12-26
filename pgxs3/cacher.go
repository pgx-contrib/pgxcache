// Package pgxs3 provides an AWS S3 [pgxcache.QueryCacher] backend powered by
// AWS SDK for Go v2.
package pgxs3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/pgx-contrib/pgxcache"
)

// metaKeyExpiresAt is the S3 user-defined metadata key that stores the
// cache item expiration time as an RFC 3339 timestamp.
// S3 normalises user-defined metadata keys to lowercase on write.
const metaKeyExpiresAt = "expires-at"

var _ pgxcache.QueryCacher = (*QueryCacher)(nil)

// QueryCacher implements [pgxcache.QueryCacher] backed by AWS S3.
type QueryCacher struct {
	// Client to interact with S3.
	Client *s3.Client
	// Bucket name in S3.
	Bucket string
}

// New creates a new [QueryCacher] using the default AWS configuration.
func New(ctx context.Context, bucket string, opts ...Option) (*QueryCacher, error) {
	c := newCacherConfig(opts...)
	cfg, err := config.LoadDefaultConfig(ctx, c.awsOptions...)
	if err != nil {
		return nil, err
	}
	return &QueryCacher{
		Client: s3.NewFromConfig(cfg),
		Bucket: bucket,
	}, nil
}

// Get retrieves a cache item from S3.
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxs3: s3 client is nil")
	}
	if r.Bucket == "" {
		return nil, errors.New("pgxs3: s3 bucket is empty")
	}
	if key == nil {
		return nil, errors.New("pgxs3: query key is nil")
	}

	row, err := r.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.Bucket),
		Key:    aws.String(key.String()),
	})
	if err != nil {
		var nerr *s3types.NotFound
		if errors.As(err, &nerr) {
			return nil, nil
		}
		var kerr *s3types.NoSuchKey
		if errors.As(err, &kerr) {
			return nil, nil
		}
		return nil, err
	}
	defer row.Body.Close()

	// Check the client-side TTL stored in object metadata.
	if v, ok := row.Metadata[metaKeyExpiresAt]; ok {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			return nil, fmt.Errorf("pgxs3: invalid %s metadata %q: %w", metaKeyExpiresAt, v, err)
		}
		if time.Now().UTC().After(t) {
			return nil, nil
		}
	}

	data, err := io.ReadAll(row.Body)
	if err != nil {
		return nil, err
	}

	item := &pgxcache.QueryItem{}
	if err := item.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return item, nil
}

// Set stores a cache item in S3. The expiration time is recorded in object
// metadata (expires-at) and enforced client-side by Get. Objects are not
// automatically deleted by S3 unless a matching lifecycle rule is configured
// on the bucket.
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, ttl time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxs3: s3 client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxs3: s3 bucket is empty")
	}
	if key == nil {
		return errors.New("pgxs3: query key is nil")
	}
	if item == nil {
		return errors.New("pgxs3: query item is nil")
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	_, err = r.Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(r.Bucket),
		Key:    aws.String(key.String()),
		Body:   bytes.NewReader(data),
		Metadata: map[string]string{
			metaKeyExpiresAt: time.Now().UTC().Add(ttl).Format(time.RFC3339Nano),
		},
	})
	return err
}

// Delete removes a single cached item from S3.
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxs3: s3 client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxs3: s3 bucket is empty")
	}
	if key == nil {
		return errors.New("pgxs3: query key is nil")
	}

	_, err := r.Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(r.Bucket),
		Key:    aws.String(key.String()),
	})
	if err != nil {
		var nerr *s3types.NotFound
		if errors.As(err, &nerr) {
			return nil
		}
		var kerr *s3types.NoSuchKey
		if errors.As(err, &kerr) {
			return nil
		}
		return err
	}
	return nil
}

// Close implements [pgxcache.QueryCacher]. The AWS SDK v2 S3 client does not
// require explicit closing, so Close is a no-op returning nil.
func (r *QueryCacher) Close() error {
	return nil
}

// Reset deletes all objects from the S3 cache bucket.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxs3: s3 client is nil")
	}
	if r.Bucket == "" {
		return errors.New("pgxs3: s3 bucket is empty")
	}

	paginator := s3.NewListObjectsV2Paginator(r.Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(r.Bucket),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return err
		}
		if len(page.Contents) == 0 {
			continue
		}

		objects := make([]s3types.ObjectIdentifier, len(page.Contents))
		for i, obj := range page.Contents {
			objects[i] = s3types.ObjectIdentifier{Key: obj.Key}
		}

		out, err := r.Client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(r.Bucket),
			Delete: &s3types.Delete{
				Objects: objects,
				Quiet:   aws.Bool(true),
			},
		})
		if err != nil {
			return err
		}
		if len(out.Errors) > 0 {
			errs := make([]error, 0, len(out.Errors))
			for _, delErr := range out.Errors {
				errs = append(errs, fmt.Errorf("s3: delete %s: %s", aws.ToString(delErr.Key), aws.ToString(delErr.Message)))
			}
			return errors.Join(errs...)
		}
	}

	return nil
}
