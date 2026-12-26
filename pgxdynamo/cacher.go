// Package pgxdynamo provides an AWS DynamoDB [pgxcache.QueryCacher] backend
// powered by AWS SDK for Go v2.
package pgxdynamo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/guregu/dynamo/v2"
	"github.com/pgx-contrib/pgxcache"
)

// Query represents a record in the DynamoDB cache table.
type Query struct {
	ID       string    `dynamo:"query_id,hash"`
	Data     []byte    `dynamo:"query_data"`
	ExpireAt time.Time `dynamo:"query_expire_at,unixtime"`
}

var _ pgxcache.QueryCacher = (*QueryCacher)(nil)

// QueryCacher implements [pgxcache.QueryCacher] backed by AWS DynamoDB.
type QueryCacher struct {
	// Client to interact with DynamoDB.
	Client *dynamodb.Client
	// Table name in DynamoDB.
	Table string
}

// New creates a new [QueryCacher] using the default AWS configuration.
func New(ctx context.Context, table string, opts ...Option) (*QueryCacher, error) {
	c := newCacherConfig(opts...)
	cfg, err := config.LoadDefaultConfig(ctx, c.awsOptions...)
	if err != nil {
		return nil, err
	}
	return &QueryCacher{
		Client: dynamodb.NewFromConfig(cfg),
		Table:  table,
	}, nil
}

// Get retrieves a cache item from DynamoDB.
func (r *QueryCacher) Get(ctx context.Context, key *pgxcache.QueryKey) (*pgxcache.QueryItem, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("pgxdynamo: dynamodb client is nil")
	}
	if r.Table == "" {
		return nil, errors.New("pgxdynamo: dynamodb table is empty")
	}
	if key == nil {
		return nil, errors.New("pgxdynamo: query key is nil")
	}

	row := &Query{}
	client := dynamo.NewFromIface(r.Client)

	err := client.Table(r.Table).Get("query_id", key.String()).One(ctx, row)
	switch {
	case err == nil:
		// Enforce client-side TTL because DynamoDB's background TTL deletion
		// can lag behind expiration.
		if row.ExpireAt.Before(time.Now().UTC()) {
			return nil, nil
		}

		item := &pgxcache.QueryItem{}
		if err := item.UnmarshalBinary(row.Data); err != nil {
			return nil, err
		}
		return item, nil
	case errors.Is(err, dynamo.ErrNotFound):
		return nil, nil
	default:
		return nil, err
	}
}

// Set stores a cache item in DynamoDB with the provided TTL.
// The table must have TTL enabled on the query_expire_at attribute for
// automatic item expiration.
func (r *QueryCacher) Set(ctx context.Context, key *pgxcache.QueryKey, item *pgxcache.QueryItem, lifetime time.Duration) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdynamo: dynamodb client is nil")
	}
	if r.Table == "" {
		return errors.New("pgxdynamo: dynamodb table is empty")
	}
	if key == nil {
		return errors.New("pgxdynamo: query key is nil")
	}
	if item == nil {
		return errors.New("pgxdynamo: query item is nil")
	}

	data, err := item.MarshalBinary()
	if err != nil {
		return err
	}

	row := &Query{
		ID:       key.String(),
		Data:     data,
		ExpireAt: time.Now().UTC().Add(lifetime),
	}

	client := dynamo.NewFromIface(r.Client)
	return client.Table(r.Table).Put(row).Run(ctx)
}

// Delete removes a single cached item from DynamoDB.
func (r *QueryCacher) Delete(ctx context.Context, key *pgxcache.QueryKey) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdynamo: dynamodb client is nil")
	}
	if r.Table == "" {
		return errors.New("pgxdynamo: dynamodb table is empty")
	}
	if key == nil {
		return errors.New("pgxdynamo: query key is nil")
	}

	_, err := r.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(r.Table),
		Key: map[string]dynamodbtypes.AttributeValue{
			"query_id": &dynamodbtypes.AttributeValueMemberS{Value: key.String()},
		},
	})
	return err
}

// Close implements [pgxcache.QueryCacher]. The AWS SDK v2 DynamoDB client does
// not require explicit closing, so Close is a no-op returning nil.
func (r *QueryCacher) Close() error {
	return nil
}

const (
	dynamoResetMaxAttempts = 10
	dynamoResetBaseBackoff = 50 * time.Millisecond
	dynamoResetMaxBackoff  = 2 * time.Second
)

// Reset deletes all items from the DynamoDB cache table.
func (r *QueryCacher) Reset(ctx context.Context) error {
	if r == nil || r.Client == nil {
		return errors.New("pgxdynamo: dynamodb client is nil")
	}
	if r.Table == "" {
		return errors.New("pgxdynamo: dynamodb table is empty")
	}

	paginator := dynamodb.NewScanPaginator(r.Client, &dynamodb.ScanInput{
		TableName:                aws.String(r.Table),
		ProjectionExpression:     aws.String("#qid"),
		ExpressionAttributeNames: map[string]string{"#qid": "query_id"},
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return err
		}

		// BatchWriteItem accepts at most 25 requests per call.
		for i := 0; i < len(page.Items); i += 25 {
			end := min(i+25, len(page.Items))
			deletes := make([]dynamodbtypes.WriteRequest, end-i)
			for j, item := range page.Items[i:end] {
				deletes[j] = dynamodbtypes.WriteRequest{
					DeleteRequest: &dynamodbtypes.DeleteRequest{Key: item},
				}
			}

			// Retry any unprocessed items returned by DynamoDB with bounded backoff.
			input := &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]dynamodbtypes.WriteRequest{r.Table: deletes},
			}
			backoff := dynamoResetBaseBackoff
			for attempt := 0; len(input.RequestItems) > 0; attempt++ {
				if attempt >= dynamoResetMaxAttempts {
					return fmt.Errorf("pgxdynamo: dynamodb reset exceeded %d retry attempts with unprocessed items remaining", dynamoResetMaxAttempts)
				}
				if attempt > 0 {
					timer := time.NewTimer(backoff)
					select {
					case <-ctx.Done():
						timer.Stop()
						return ctx.Err()
					case <-timer.C:
					}
					backoff = min(backoff*2, dynamoResetMaxBackoff)
				}

				out, err := r.Client.BatchWriteItem(ctx, input)
				if err != nil {
					return err
				}
				input.RequestItems = out.UnprocessedItems
			}
		}
	}

	return nil
}
