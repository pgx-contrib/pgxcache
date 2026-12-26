# pgxcache

[![CI](https://github.com/pgx-contrib/pgxcache/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxcache/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxcache)](https://github.com/pgx-contrib/pgxcache/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxcache.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxcache)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxcache)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)

Query result caching layer for [pgx v5](https://github.com/jackc/pgx).

## Features

- Transparent caching of `Query`, `QueryRow`, `Exec`, and `SendBatch` results
- Inline SQL annotation directives control caching per query
- Built-in `MemoryQueryCacher` backed by [ristretto](https://github.com/dgraph-io/ristretto)
- Pluggable `QueryCacher` interface — bring your own backend (Redis, Memcached, etc.)
- Works with any `pgx`-compatible connection: `*pgx.Conn`, `*pgxpool.Pool`, or `pgx.Tx`

## Installation

```bash
go get github.com/pgx-contrib/pgxcache
```

Optional per-backend submodules (install only the backend you need):

```bash
go get github.com/pgx-contrib/pgxcache/pgxredis      # Redis (go-redis/v9)
go get github.com/pgx-contrib/pgxcache/pgxdynamo     # AWS DynamoDB
go get github.com/pgx-contrib/pgxcache/pgxs3         # AWS S3
go get github.com/pgx-contrib/pgxcache/pgxfirestore  # Google Cloud Firestore
go get github.com/pgx-contrib/pgxcache/pgxdatastore  # Google Cloud Datastore
go get github.com/pgx-contrib/pgxcache/pgxgcs        # Google Cloud Storage
```

## Usage

### Basic pool setup

```go
pool, err := pgxpool.New(ctx, os.Getenv("PGX_DATABASE_URL"))
if err != nil {
    panic(err)
}

cacher, err := pgxcache.NewMemoryQueryCacher()
if err != nil {
    panic(err)
}
defer cacher.Close()

querier := pgxcache.New(pool,
    pgxcache.WithCacher(cacher),
    // Default options applied when a query has no inline annotations.
    pgxcache.WithMinRows(1),
    pgxcache.WithMaxRows(1000),
    pgxcache.WithMaxLifetime(30*time.Second),
    pgxcache.IgnoreSQLContains("pg_catalog"),
)

rows, err := querier.Query(ctx, "SELECT id, name FROM users WHERE active = $1", true)
```

### Per-query annotations

Embed cache directives in SQL comments. Annotations override the default `Options` for that query:

```sql
-- @cache-max-lifetime 5m
-- @cache-min-rows 1
-- @cache-max-rows 500
SELECT id, name FROM users WHERE active = true
```

```go
rows, err := querier.Query(ctx, `
    -- @cache-max-lifetime 5m
    -- @cache-min-rows 1
    SELECT id, name FROM users WHERE active = $1`, true)
```

### Backend submodules

#### Redis (`github.com/pgx-contrib/pgxcache/pgxredis`)

```go
client := redis.NewUniversalClient(&redis.UniversalOptions{
    Addrs: []string{"localhost:6379"},
})
defer client.Close()

cacher := pgxredis.New(client,
    pgxredis.WithPrefix("pgxcache:"),
    pgxredis.WithScanCount(200),
)
querier := pgxcache.New(pool, pgxcache.WithCacher(cacher), pgxcache.WithMaxLifetime(30*time.Second))
```

#### AWS DynamoDB (`github.com/pgx-contrib/pgxcache/pgxdynamo`) & S3 (`github.com/pgx-contrib/pgxcache/pgxs3`)

```go
dynamoCacher, err := pgxdynamo.New(ctx, "queries", pgxdynamo.WithAWSOptions(config.WithRegion("us-east-1")))
s3Cacher, err := pgxs3.New(ctx, "queries", pgxs3.WithAWSOptions(config.WithRegion("us-east-1")))
```

#### GCP Firestore (`pgxfirestore`), Datastore (`pgxdatastore`) & Cloud Storage (`pgxgcs`)

```go
fsCacher := pgxfirestore.New(firestoreClient, "queries")
dsCacher := pgxdatastore.New(datastoreClient, "queries")
gcsCacher := pgxgcs.New(storageClient, "queries")
```

### Custom cacher

Implement the `QueryCacher` interface to use any cache backend:

```go
type QueryCacher interface {
    Get(ctx context.Context, key *QueryKey) (*QueryItem, error)
    Set(ctx context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error
    Delete(ctx context.Context, key *QueryKey) error
    Reset(ctx context.Context) error
    Close() error
}
```

## Annotation directives

| Directive | Value | Description |
|---|---|---|
| `@cache-max-lifetime` | `<n>s`, `<n>m`, `<n>h`, `<n>d` | How long to cache the result |
| `@cache-min-rows` | `<n>` | Skip caching if the result has fewer than `n` rows |
| `@cache-max-rows` | `<n>` | Skip caching if the result has more than `n` rows |

## Development

### DevContainer

Open in VS Code with the Dev Containers extension. The environment provides Go,
PostgreSQL 18, and Nix automatically.

```
PGX_DATABASE_URL=postgres://vscode@postgres:5432/pgxcache?sslmode=disable
```

### Nix

```bash
nix develop          # enter shell with Go
go tool ginkgo run -r
```

### Run tests

```bash
# Unit tests only (no database required)
go tool ginkgo run -r

# With integration tests
export PGX_DATABASE_URL="postgres://localhost/pgxcache?sslmode=disable"
go tool ginkgo run -r
```

## License

[MIT](LICENSE)
