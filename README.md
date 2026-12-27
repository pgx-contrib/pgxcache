# pgxcache

[![CI](https://github.com/pgx-contrib/pgxcache/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxcache/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxcache)](https://github.com/pgx-contrib/pgxcache/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxcache.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxcache)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxcache)](LICENSE)
[![Go Version](https://img.shields.io/github/go-mod/go-version/pgx-contrib/pgxcache)](go.mod)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)

Query result caching layer for [pgx v5](https://github.com/jackc/pgx).

## Features

- Transparent caching of `Query`, `QueryRow`, and `SendBatch` results (`Exec`, `CopyFrom`, and `Prepare` pass through uncached)
- Inline SQL annotation directives control caching per query
- Built-in `MemoryQueryCacher` backed by [ristretto/v2](https://pkg.go.dev/github.com/dgraph-io/ristretto/v2)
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

Embed cache directives in SQL comments (`-- ...` or `/* ... */`). Inline annotations **replace** the entire default `QueryOptions` for that query (unset fields default to zero, so include `@cache-max-lifetime` whenever any directive is used):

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

`pgxdynamo` requires TTL enabled on the `query_expire_at` attribute for automatic expiration. `pgxs3` stores expiration time in `expires-at` object metadata enforced client-side by `Get`; configure a bucket lifecycle rule for automatic deletion.

#### GCP Firestore (`github.com/pgx-contrib/pgxcache/pgxfirestore`), Datastore (`github.com/pgx-contrib/pgxcache/pgxdatastore`) & Cloud Storage (`github.com/pgx-contrib/pgxcache/pgxgcs`)

```go
fsCacher := pgxfirestore.New(firestoreClient, "queries")
dsCacher := pgxdatastore.New(datastoreClient, "queries")
gcsCacher := pgxgcs.New(storageClient, "queries")
```

`pgxredis`, `pgxfirestore`, `pgxdatastore`, and `pgxgcs` accept `WithCloseClient(true)` if you want `Close()` to close the underlying caller-provided client (defaults to `false`).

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

## Options

Additional `Querier` options: `WithOptions`, `WithTypeMap`, `WithErrorHandler`, `WithFilter`, `Accept`, `Ignore`, and `IgnoreSQLContains`.

`MemoryQueryCacher` options: `WithMemoryMaxCost`, `WithMemoryNumCounters`, and `WithMemoryBufferItems`.

Core types and helpers: `QuerierTx`, `QueryOptions`, `QueryKey`, `QueryItem`, and `ParseQueryOptions`.

## Annotation directives

Directives are parsed only inside SQL comments (`-- ...` or `/* ... */`), skipping string literals, quoted identifiers, and dollar-quoted strings.

| Directive | Value | Description |
|---|---|---|
| `@cache-max-lifetime` | Non-negative `time.ParseDuration` string (e.g. `500ms`, `30s`, `1m30s`, `1h`), `<n>d`, or `0` | How long to cache the result (`0` disables caching) |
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
go tool ginkgo run -r --race
```

### Run tests

```bash
# Root module unit tests only (no database required)
go tool ginkgo run -r --race

# With integration tests
export PGX_DATABASE_URL="postgres://localhost/pgxcache?sslmode=disable"
go tool ginkgo run -r --race

# Backend submodules have their own go.mod; run tests inside each directory
(cd pgxredis && go tool ginkgo run -r --race)
```

## License

[MIT](LICENSE)
