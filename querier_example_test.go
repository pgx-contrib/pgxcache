package pgxcache_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgx-contrib/pgxcache"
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

	cacher, err := pgxcache.NewMemoryQueryCacher()
	if err != nil {
		panic(err)
	}
	defer cacher.Close()

	querier := pgxcache.New(pool,
		pgxcache.WithCacher(cacher),
		pgxcache.WithMaxLifetime(30*time.Second),
		pgxcache.WithMinRows(1),
		pgxcache.WithMaxRows(100),
		pgxcache.IgnoreSQLContains("pg_catalog"),
	)

	type Organization struct {
		Name string `db:"name"`
	}

	rows, err := querier.Query(ctx, "SELECT * FROM organization")
	if err != nil {
		panic(err)
	}
	defer rows.Close()

	for rows.Next() {
		organization, err := pgx.RowToStructByName[Organization](rows)
		if err != nil {
			panic(err)
		}

		fmt.Println(organization.Name)
	}
}
