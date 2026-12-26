// Package pgxcache provides a transparent query result caching layer for
// [github.com/jackc/pgx/v5] connections, pools, and transactions.
package pgxcache

import (
	"context"
	"errors"
	"io"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	errNilQuerier = errors.New("pgxcache: nil querier")
	errBeforeNext = errors.New("pgxcache: no current row")
)

// Queryable is the pgx execution interface wrapped by [Querier].
type Queryable interface {
	// Begin starts a transaction or pseudo nested transaction.
	Begin(ctx context.Context) (pgx.Tx, error)
	// Exec executes a query that doesn't return rows.
	Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error)
	// Query executes a query that returns rows, typically a SELECT.
	Query(ctx context.Context, query string, args ...any) (pgx.Rows, error)
	// QueryRow executes a query that is expected to return at most one row. QueryRow will always return a non-nil value.
	QueryRow(ctx context.Context, query string, args ...any) pgx.Row
	// SendBatch sends a batch of queries to the server.
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	// CopyFrom copies data from source to table.
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error)
}

var _ Queryable = (*Querier)(nil)

// Querier wraps a [Queryable] (such as [*pgxpool.Pool], [*pgx.Conn], or
// [pgx.Tx]) and caches query results using a [QueryCacher].
type Querier struct {
	querier Queryable
	config  *config
}

// New creates a new [Querier] wrapping q and configured with opts.
func New(q Queryable, opts ...Option) *Querier {
	return &Querier{
		querier: q,
		config:  newConfig(opts...),
	}
}

func (x *Querier) cfg() *config {
	if x != nil && x.config != nil {
		return x.config
	}
	return defaultConfig
}

func (x *Querier) shouldCache(ctx context.Context, query string, args []any) bool {
	cfg := x.cfg()
	if len(cfg.filters) == 0 {
		return true
	}
	ev := Event{SQL: query, Args: args}
	for _, fn := range cfg.filters {
		if !fn(ctx, ev) {
			return false
		}
	}
	return true
}

// Begin implements [Queryable].
func (x *Querier) Begin(ctx context.Context) (pgx.Tx, error) {
	if x == nil || x.querier == nil {
		return nil, errNilQuerier
	}

	tx, err := x.querier.Begin(ctx)
	if err != nil {
		return nil, err
	}

	return &QuerierTx{
		tx:     tx,
		config: x.cfg(),
	}, nil
}

// Close closes the underlying pool if it supports Close().
func (x *Querier) Close() {
	if x == nil || x.querier == nil {
		return
	}

	type Pool interface {
		Close()
	}

	if pool, ok := x.querier.(Pool); ok {
		pool.Close()
	}
}

// CopyFrom implements [Queryable].
func (x *Querier) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	if x == nil || x.querier == nil {
		return 0, errNilQuerier
	}
	return x.querier.CopyFrom(ctx, table, columns, source)
}

// Exec executes a query that doesn't return rows without consulting or populating the cache.
func (x *Querier) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	if x == nil || x.querier == nil {
		return pgconn.CommandTag{}, errNilQuerier
	}
	return x.querier.Exec(ctx, query, args...)
}

// Query executes a query that returns rows, serving from or recording into the
// configured [QueryCacher] when eligible.
func (x *Querier) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	if x == nil || x.querier == nil {
		return nil, errNilQuerier
	}

	cfg := x.cfg()

	// parse the query options
	options, err := x.options(query)
	if err != nil {
		return nil, err
	}

	cacheable := options != nil && cfg.cacher != nil && x.shouldCache(ctx, query, args)

	// get the cached item
	if cacheable {
		item, err := x.get(ctx, query, args)
		switch {
		case err != nil:
			return nil, err
		case item != nil:
			return &Rows{item: item, index: -1, registry: cfg.registry()}, nil
		}
	}

	// get the rows
	rows, err := x.querier.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}

	// we should not cache the item
	if !cacheable {
		return rows, nil
	}

	recorder := &RowsRecorder{
		rows: rows,
		item: &QueryItem{},
		// cache the item after scanning
		cache: func(item *QueryItem) error {
			key := &QueryKey{
				SQL:  query,
				Args: args,
			}
			err := x.set(ctx, key, item, options)
			cfg.handleError(ctx, err)
			return err
		},
	}

	return recorder, nil
}

// QueryRow executes a query expected to return at most one row, serving from or
// recording into the configured [QueryCacher] when eligible.
func (x *Querier) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	if x == nil || x.querier == nil {
		return &RowError{err: errNilQuerier}
	}

	cfg := x.cfg()

	// parse the query options
	options, err := x.options(query)
	if err != nil {
		return &RowError{err: err}
	}

	cacheable := options != nil && cfg.cacher != nil && x.shouldCache(ctx, query, args)

	// get the cached item
	if cacheable {
		item, err := x.get(ctx, query, args)
		switch {
		case err != nil:
			return &RowError{err: err}
		case item != nil:
			return &Row{item: item, registry: cfg.registry()}
		}
	}

	// we should not cache the item
	if !cacheable {
		return x.querier.QueryRow(ctx, query, args...)
	}

	// get the row
	rows, err := x.querier.Query(ctx, query, args...)
	if err != nil {
		return &RowError{err: err}
	}

	// return the row recorder
	return &RowRecorder{
		rows:   rows,
		result: &QueryItem{},
		// cache the item after scanning
		cache: func(item *QueryItem) error {
			key := &QueryKey{
				SQL:  query,
				Args: args,
			}
			err := x.set(ctx, key, item, options)
			cfg.handleError(ctx, err)
			return err
		},
	}
}

// SendBatch sends a batch of queries, serving from cache only when every queued
// query is eligible and present in cache.
func (x *Querier) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if x == nil || x.querier == nil {
		return &BatchError{err: errNilQuerier}
	}

	cfg := x.cfg()
	if batch == nil || len(batch.QueuedQueries) == 0 || cfg.cacher == nil {
		return x.querier.SendBatch(ctx, batch)
	}

	refresh := func() pgx.BatchResults {
		return &BatchRecorder{
			batch: x.querier.SendBatch(ctx, batch),
			cache: func(index int, item *QueryItem) error {
				if index < 0 || index >= len(batch.QueuedQueries) {
					return nil
				}
				query := batch.QueuedQueries[index]
				if !x.shouldCache(ctx, query.SQL, query.Arguments) {
					return nil
				}
				options, err := x.options(query.SQL)
				if err != nil || options == nil {
					return nil
				}
				key := &QueryKey{
					SQL:  query.SQL,
					Args: query.Arguments,
				}
				err = x.set(ctx, key, item, options)
				cfg.handleError(ctx, err)
				return err
			},
		}
	}

	querier := &BatchQuerier{registry: cfg.registry()}
	for _, query := range batch.QueuedQueries {
		if !x.shouldCache(ctx, query.SQL, query.Arguments) {
			return refresh()
		}
		options, err := x.options(query.SQL)
		if err != nil || options == nil {
			return refresh()
		}
		item, err := x.get(ctx, query.SQL, query.Arguments)
		switch {
		case err != nil:
			return refresh()
		case item != nil:
			querier.batch = append(querier.batch, item)
		default:
			return refresh()
		}
	}

	return querier
}

func (x *Querier) get(ctx context.Context, query string, args []any) (*QueryItem, error) {
	cacher := x.cfg().cacher
	if cacher == nil {
		return nil, nil
	}

	key := &QueryKey{
		SQL:  query,
		Args: args,
	}

	return cacher.Get(ctx, key)
}

func (x *Querier) set(ctx context.Context, key *QueryKey, item *QueryItem, opts *QueryOptions) error {
	cacher := x.cfg().cacher
	if cacher == nil || opts == nil {
		return nil
	}
	if opts.MaxLifetime == 0 {
		return nil
	}
	count := len(item.Rows)
	if opts.MinRows > 0 && count < opts.MinRows {
		return nil
	}
	if opts.MaxRows > 0 && count > opts.MaxRows {
		return nil
	}
	return cacher.Set(ctx, key, item, opts.MaxLifetime)
}

func (x *Querier) options(query string) (*QueryOptions, error) {
	options, err := ParseQueryOptions(query)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return x.cfg().options, nil
	}
	return options, nil
}

var _ pgx.Tx = (*QuerierTx)(nil)

// QuerierTx wraps a [pgx.Tx] with the caching configuration of its parent [Querier].
type QuerierTx struct {
	tx     pgx.Tx
	config *config
}

// Begin implements [pgx.Tx].
func (q *QuerierTx) Begin(ctx context.Context) (pgx.Tx, error) {
	return q.Queryable().Begin(ctx)
}

// Commit implements [pgx.Tx].
func (q *QuerierTx) Commit(ctx context.Context) error {
	return q.tx.Commit(ctx)
}

// Rollback implements [pgx.Tx].
func (q *QuerierTx) Rollback(ctx context.Context) error {
	return q.tx.Rollback(ctx)
}

// Conn implements [pgx.Tx].
func (q *QuerierTx) Conn() *pgx.Conn {
	return q.tx.Conn()
}

// CopyFrom implements [pgx.Tx].
func (q *QuerierTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	return q.Queryable().CopyFrom(ctx, table, columns, source)
}

// Exec implements [pgx.Tx].
func (q *QuerierTx) Exec(ctx context.Context, query string, args ...any) (commandTag pgconn.CommandTag, err error) {
	return q.Queryable().Exec(ctx, query, args...)
}

// LargeObjects implements [pgx.Tx].
func (q *QuerierTx) LargeObjects() pgx.LargeObjects {
	return q.tx.LargeObjects()
}

// Prepare implements [pgx.Tx].
func (q *QuerierTx) Prepare(ctx context.Context, name string, query string) (*pgconn.StatementDescription, error) {
	return q.tx.Prepare(ctx, name, query)
}

// Query implements [pgx.Tx].
func (q *QuerierTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return q.Queryable().Query(ctx, query, args...)
}

// QueryRow implements [pgx.Tx].
func (q *QuerierTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return q.Queryable().QueryRow(ctx, query, args...)
}

// SendBatch implements [pgx.Tx].
func (q *QuerierTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return q.Queryable().SendBatch(ctx, batch)
}

// Queryable returns a [Querier] scoped to this transaction.
func (q *QuerierTx) Queryable() Queryable {
	return &Querier{
		querier: q.tx,
		config:  q.config,
	}
}

var _ pgx.Row = (*Row)(nil)

// Row is a wrapper around pgx.Row.
type Row struct {
	item     *QueryItem
	registry *pgtype.Map
}

// Scan implements pgx.Row.
func (r *Row) Scan(values ...any) error {
	if r == nil || r.item == nil || len(r.item.Rows) <= 0 {
		return pgx.ErrNoRows
	}

	// prepare the scanner
	scanner := &RowScanner{
		row:      r.item.Rows[0],
		fields:   r.item.Fields,
		registry: r.registry,
	}

	// done!
	return scanner.Scan(values...)
}

var _ pgx.Row = (*RowRecorder)(nil)

// RowRecorder is a wrapper around pgx.Row that records the row for caching.
type RowRecorder struct {
	rows   pgx.Rows
	result *QueryItem
	cache  func(*QueryItem) error
}

// Scan implements pgx.Row.
func (r *RowRecorder) Scan(values ...any) error {
	// close the rows
	defer r.rows.Close()

	if err := r.rows.Err(); err != nil {
		return err
	}

	if !r.rows.Next() {
		err := r.rows.Err()
		// check the error
		switch err {
		case nil:
			return pgx.ErrNoRows
		default:
			return err
		}
	}

	// cache the command tag and field descriptions
	r.result.CommandTag = r.rows.CommandTag().String()
	r.result.Fields = r.rows.FieldDescriptions()
	r.result.Rows = append(r.result.Rows, r.RawValues())

	if err := r.rows.Scan(values...); err != nil {
		return err
	}

	// best-effort cache write; do not fail a valid query on cache error
	if r.cache != nil {
		_ = r.cache(r.result)
	}

	return nil
}

// RawValues returns a deep copy of the current row's raw values.
func (r *RowRecorder) RawValues() [][]byte {
	return cloneRawValues(r.rows.RawValues())
}

func cloneRawValues(source [][]byte) [][]byte {
	if source == nil {
		return nil
	}
	target := make([][]byte, len(source))
	for index, col := range source {
		if col == nil {
			continue
		}
		data := make([]byte, len(col))
		copy(data, col)
		target[index] = data
	}
	return target
}

var _ pgx.Row = (*RowError)(nil)

// RowError is a wrapper around pgx.Row that returns an error.
type RowError struct {
	err error
}

// Scan implements pgx.Row.
func (e RowError) Scan(values ...any) error {
	return e.err
}

var _ pgx.Row = (*RowScanner)(nil)

// RowScanner is a wrapper around pgx.Row that scans the values.
type RowScanner struct {
	registry *pgtype.Map
	row      [][]byte
	fields   []pgconn.FieldDescription
}

// Scan implements pgx.Row.
func (r *RowScanner) Scan(values ...any) error {
	// scan the row
	return pgx.ScanRow(r.registry, r.fields, r.row, values...)
}

var _ pgx.Rows = (*Rows)(nil)

// Rows is a wrapper around pgx.Rows that caches the rows.
type Rows struct {
	registry *pgtype.Map
	item     *QueryItem
	index    int
}

// Close implements pgx.Rows.
func (r *Rows) Close() {
	// no-op
}

// CommandTag implements pgx.Rows.
func (r *Rows) CommandTag() pgconn.CommandTag {
	return pgconn.NewCommandTag(r.item.CommandTag)
}

// Conn implements pgx.Rows.
func (r *Rows) Conn() *pgx.Conn {
	return nil
}

// Err implements pgx.Rows.
func (r *Rows) Err() error {
	return nil
}

// FieldDescriptions implements pgx.Rows.
func (r *Rows) FieldDescriptions() []pgconn.FieldDescription {
	return r.item.Fields
}

// Next implements pgx.Rows.
func (r *Rows) Next() bool {
	r.index++
	// done!
	return r.index < len(r.item.Rows)
}

// Scan implements pgx.Rows.
func (r *Rows) Scan(values ...any) error {
	if r.index < 0 {
		return errBeforeNext
	}

	if r.index >= len(r.item.Rows) {
		return pgx.ErrNoRows
	}

	// prepare the row scanner
	scanner := &RowScanner{
		row:      r.item.Rows[r.index],
		fields:   r.item.Fields,
		registry: r.registry,
	}

	// done!
	return scanner.Scan(values...)
}

// Values implements pgx.Rows.
func (r *Rows) Values() ([]any, error) {
	if r.index < 0 {
		return nil, errBeforeNext
	}

	if r.index >= len(r.item.Rows) {
		return nil, pgx.ErrNoRows
	}

	// prepare the row scanner
	scanner := &RowScanner{
		row:      r.item.Rows[r.index],
		fields:   r.item.Fields,
		registry: r.registry,
	}

	values := make([]any, len(r.item.Fields))
	// scan the values
	if err := scanner.Scan(values...); err != nil {
		return nil, err
	}

	return values, nil
}

// RawValues implements pgx.Rows.
func (r *Rows) RawValues() [][]byte {
	if r.index < 0 {
		return nil
	}

	if r.index >= len(r.item.Rows) {
		return nil
	}

	return r.item.Rows[r.index]
}

// TypeMap implements pgx.Rows.
func (r *Rows) TypeMap() *pgtype.Map {
	return r.registry
}

var _ pgx.Rows = (*RowsRecorder)(nil)

// RowsRecorder is a wrapper around pgx.Rows that records the rows.
type RowsRecorder struct {
	err       error
	rows      pgx.Rows
	item      *QueryItem
	cache     func(*QueryItem) error
	exhausted bool
	closed    bool
}

// Err implements pgx.Rows.
func (r *RowsRecorder) Err() error {
	// check the rows error
	if err := r.rows.Err(); err != nil {
		return err
	}

	return r.err
}

// Conn implements pgx.Rows.
func (r *RowsRecorder) Conn() *pgx.Conn {
	return r.rows.Conn()
}

// Close implements pgx.Rows.
func (r *RowsRecorder) Close() {
	if r.closed {
		return
	}
	r.closed = true

	rowsErr := r.rows.Err()
	if r.exhausted && rowsErr == nil {
		// cache the command tag and field descriptions while rows is open
		r.item.CommandTag = r.rows.CommandTag().String()
		r.item.Fields = r.rows.FieldDescriptions()
	}

	// close the rows
	r.rows.Close()

	// only cache complete, error-free results; do not fail caller on cache write error
	if r.exhausted && rowsErr == nil && r.rows.Err() == nil && r.cache != nil {
		_ = r.cache(r.item)
	}
}

// CommandTag implements pgx.Rows.
func (r *RowsRecorder) CommandTag() pgconn.CommandTag {
	return r.rows.CommandTag()
}

// FieldDescriptions implements pgx.Rows.
func (r *RowsRecorder) FieldDescriptions() []pgconn.FieldDescription {
	return r.rows.FieldDescriptions()
}

// Next implements pgx.Rows.
func (r *RowsRecorder) Next() bool {
	// move to the next row
	if r.rows.Next() {
		// add the row
		r.item.Rows = append(r.item.Rows, cloneRawValues(r.rows.RawValues()))
		// done!
		return true
	}

	r.exhausted = true
	return false
}

// RawValues implements pgx.Rows.
func (r *RowsRecorder) RawValues() [][]byte {
	return r.rows.RawValues()
}

// Scan implements pgx.Rows.
func (r *RowsRecorder) Scan(values ...any) error {
	return r.rows.Scan(values...)
}

// Values implements pgx.Rows.
func (r *RowsRecorder) Values() ([]any, error) {
	return r.rows.Values()
}

// TypeMap implements pgx.Rows.
func (r *RowsRecorder) TypeMap() *pgtype.Map {
	return r.rows.TypeMap()
}

var _ pgx.Rows = (*RowsError)(nil)

// RowsError is a wrapper around pgx.Rows that returns an error.
type RowsError struct {
	err error
}

// Close implements pgx.Rows.
func (r *RowsError) Close() {}

// CommandTag implements pgx.Rows.
func (r *RowsError) CommandTag() pgconn.CommandTag {
	return pgconn.CommandTag{}
}

// Conn implements pgx.Rows.
func (r *RowsError) Conn() *pgx.Conn {
	return nil
}

// Err implements pgx.Rows.
func (r *RowsError) Err() error {
	return r.err
}

// FieldDescriptions implements pgx.Rows.
func (r *RowsError) FieldDescriptions() []pgconn.FieldDescription {
	return nil
}

// Next implements pgx.Rows.
func (r *RowsError) Next() bool {
	return false
}

// RawValues implements pgx.Rows.
func (r *RowsError) RawValues() [][]byte {
	return nil
}

// Scan implements pgx.Rows.
func (r *RowsError) Scan(dest ...any) error {
	return r.err
}

// Values implements pgx.Rows.
func (r *RowsError) Values() ([]any, error) {
	return nil, r.err
}

// TypeMap implements pgx.Rows.
func (r *RowsError) TypeMap() *pgtype.Map {
	return nil
}

var _ pgx.BatchResults = (*BatchQuerier)(nil)

// BatchQuerier is a wrapper around pgx.BatchResults that records the batch results.
type BatchQuerier struct {
	registry *pgtype.Map
	batch    []*QueryItem
	index    int
}

// Exec implements pgx.BatchResults.
func (b *BatchQuerier) Exec() (pgconn.CommandTag, error) {
	if b.index >= len(b.batch) {
		return pgconn.CommandTag{}, io.EOF
	}

	item := b.batch[b.index]
	// next
	b.index++
	// done!
	return pgconn.NewCommandTag(item.CommandTag), nil
}

// Query implements pgx.BatchResults.
func (b *BatchQuerier) Query() (pgx.Rows, error) {
	if b.index >= len(b.batch) {
		return nil, io.EOF
	}

	item := b.batch[b.index]
	// next
	b.index++
	// done!
	return &Rows{item: item, index: -1, registry: b.registry}, nil
}

// QueryRow implements pgx.BatchResults.
func (b *BatchQuerier) QueryRow() pgx.Row {
	if b.index >= len(b.batch) {
		return &RowError{err: io.EOF}
	}

	item := b.batch[b.index]
	// next
	b.index++
	// done!
	return &Row{item: item, registry: b.registry}
}

// Close implements pgx.BatchResults.
func (b *BatchQuerier) Close() error {
	return nil
}

// Tx implements pgx.BatchResults. Cached results never begin a transaction, because the
// query that begins one is never cached, so a batch that begins a transaction is always
// served by a BatchRecorder.
func (b *BatchQuerier) Tx() pgx.Tx {
	return nil
}

var _ pgx.BatchResults = (*BatchRecorder)(nil)

// BatchRecorder is a wrapper around pgx.BatchResults that records the batch results.
type BatchRecorder struct {
	batch pgx.BatchResults
	cache func(int, *QueryItem) error
	index int
}

// Exec implements pgx.BatchResults.
func (b *BatchRecorder) Exec() (pgconn.CommandTag, error) {
	b.index++
	tag, err := b.batch.Exec()
	if err != nil {
		return tag, err
	}

	// done!
	return tag, nil
}

// Query implements pgx.BatchResults.
func (b *BatchRecorder) Query() (pgx.Rows, error) {
	index := b.index
	b.index++

	rows, err := b.batch.Query()
	if err != nil {
		return nil, err
	}

	// prepare record
	recorder := &RowsRecorder{
		rows: rows,
		item: &QueryItem{},
		// cache the item after scanning
		cache: func(item *QueryItem) error {
			return b.cache(index, item)
		},
	}

	// done!
	return recorder, nil
}

// QueryRow implements pgx.BatchResults.
func (b *BatchRecorder) QueryRow() pgx.Row {
	index := b.index
	b.index++

	rows, err := b.batch.Query()
	if err != nil {
		return &RowError{err: err}
	}

	// prepare record
	recorder := &RowRecorder{
		rows:   rows,
		result: &QueryItem{},
		// cache the item after scanning
		cache: func(item *QueryItem) error {
			return b.cache(index, item)
		},
	}

	// done
	return recorder
}

// Close implements pgx.BatchResults.
func (b *BatchRecorder) Close() error {
	return b.batch.Close()
}

// Tx implements pgx.BatchResults. It returns the transaction begun by pgx.Batch.BeginTx, if any.
func (b *BatchRecorder) Tx() pgx.Tx {
	return b.batch.Tx()
}

var _ pgx.BatchResults = (*BatchError)(nil)

// BatchError is a wrapper around pgx.BatchResults that returns an error.
type BatchError struct {
	err error
}

// Exec implements pgx.BatchResults.
func (b *BatchError) Exec() (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, b.err
}

// Query implements pgx.BatchResults.
func (b *BatchError) Query() (pgx.Rows, error) {
	return nil, b.err
}

// QueryRow implements pgx.BatchResults.
func (b *BatchError) QueryRow() pgx.Row {
	return &RowError{err: b.err}
}

// Close implements pgx.BatchResults.
func (b *BatchError) Close() error {
	return b.err
}

// Tx implements pgx.BatchResults.
func (b *BatchError) Tx() pgx.Tx {
	return nil
}
