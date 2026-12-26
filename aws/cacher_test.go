package aws_test

import (
	"context"
	"fmt"
	"os"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgx-contrib/pgxcache"
	"github.com/pgx-contrib/pgxcache/aws"
)

func ExampleNewDynamoQueryCacher() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	ctx := context.Background()
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		panic(err)
	}

	conn, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	cacher, err := aws.NewDynamoQueryCacher(
		ctx,
		"queries",
		aws.WithAWSOptions(awsconfig.WithRegion("us-east-1")),
	)
	if err != nil {
		panic(err)
	}
	defer cacher.Close()

	querier := pgxcache.New(
		conn,
		pgxcache.WithCacher(cacher),
		pgxcache.WithMaxLifetime(30*time.Second),
		pgxcache.WithMaxRows(1),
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

func ExampleNewS3QueryCacher() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	ctx := context.Background()
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		panic(err)
	}

	conn, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	cacher, err := aws.NewS3QueryCacher(
		ctx,
		"queries",
		aws.WithAWSOptions(awsconfig.WithRegion("us-east-1")),
	)
	if err != nil {
		panic(err)
	}
	defer cacher.Close()

	querier := pgxcache.New(
		conn,
		pgxcache.WithCacher(cacher),
		pgxcache.WithMaxLifetime(30*time.Second),
		pgxcache.WithMaxRows(1),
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
