package pgxredis_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/pgxredis"
	"github.com/redis/go-redis/v9"
)

func ExampleNew() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	client := redis.NewUniversalClient(&redis.UniversalOptions{})
	defer client.Close()

	cacher := pgxredis.New(client,
		pgxredis.WithPrefix("pgxcache:"),
		pgxredis.WithScanCount(200),
	)
	defer cacher.Close()

	querier := pgxcache.New(pool,
		pgxcache.WithCacher(cacher),
		pgxcache.WithMaxLifetime(30*time.Second),
		pgxcache.WithMaxRows(100),
	)

	rows, err := querier.Query(ctx, "SELECT * FROM customer")
	if err != nil {
		panic(err)
	}
	defer rows.Close()

	type Customer struct {
		FirstName string `db:"first_name"`
		LastName  string `db:"last_name"`
	}

	for rows.Next() {
		customer, err := pgx.RowToStructByName[Customer](rows)
		if err != nil {
			panic(err)
		}

		fmt.Println(customer.FirstName)
	}
}
