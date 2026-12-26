package pgxcache

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// ---------------------------------------------------------------------------
// Mock types
// ---------------------------------------------------------------------------

var _ pgx.Rows = (*MockRows)(nil)

type MockRows struct {
	CloseFn             func()
	ErrFn               func() error
	CommandTagFn        func() pgconn.CommandTag
	FieldDescriptionsFn func() []pgconn.FieldDescription
	NextFn              func() bool
	ScanFn              func(dest ...any) error
	ValuesFn            func() ([]any, error)
	RawValuesFn         func() [][]byte
	ConnFn              func() *pgx.Conn
	TypeMapFn           func() *pgtype.Map
}

func (m *MockRows) Close() {
	if m.CloseFn != nil {
		m.CloseFn()
	}
}

func (m *MockRows) Err() error {
	if m.ErrFn != nil {
		return m.ErrFn()
	}
	return nil
}

func (m *MockRows) CommandTag() pgconn.CommandTag {
	if m.CommandTagFn != nil {
		return m.CommandTagFn()
	}
	return pgconn.CommandTag{}
}

func (m *MockRows) FieldDescriptions() []pgconn.FieldDescription {
	if m.FieldDescriptionsFn != nil {
		return m.FieldDescriptionsFn()
	}
	return nil
}

func (m *MockRows) Next() bool {
	if m.NextFn != nil {
		return m.NextFn()
	}
	return false
}

func (m *MockRows) Scan(dest ...any) error {
	if m.ScanFn != nil {
		return m.ScanFn(dest...)
	}
	return nil
}

func (m *MockRows) Values() ([]any, error) {
	if m.ValuesFn != nil {
		return m.ValuesFn()
	}
	return nil, nil
}

func (m *MockRows) RawValues() [][]byte {
	if m.RawValuesFn != nil {
		return m.RawValuesFn()
	}
	return nil
}

func (m *MockRows) Conn() *pgx.Conn {
	if m.ConnFn != nil {
		return m.ConnFn()
	}
	return nil
}

func (m *MockRows) TypeMap() *pgtype.Map {
	if m.TypeMapFn != nil {
		return m.TypeMapFn()
	}
	return nil
}

var _ pgx.BatchResults = (*MockBatchResults)(nil)

type MockBatchResults struct {
	ExecFn     func() (pgconn.CommandTag, error)
	QueryFn    func() (pgx.Rows, error)
	QueryRowFn func() pgx.Row
	CloseFn    func() error
	TxFn       func() pgx.Tx
}

func (m *MockBatchResults) Tx() pgx.Tx {
	if m.TxFn != nil {
		return m.TxFn()
	}
	return nil
}

func (m *MockBatchResults) Exec()(pgconn.CommandTag, error) {
	if m.ExecFn != nil {
		return m.ExecFn()
	}
	return pgconn.CommandTag{}, nil
}

func (m *MockBatchResults) Query() (pgx.Rows, error) {
	if m.QueryFn != nil {
		return m.QueryFn()
	}
	return nil, nil
}

func (m *MockBatchResults) QueryRow() pgx.Row {
	if m.QueryRowFn != nil {
		return m.QueryRowFn()
	}
	return nil
}

func (m *MockBatchResults) Close() error {
	if m.CloseFn != nil {
		return m.CloseFn()
	}
	return nil
}

var _ QueryCacher = (*MockCacher)(nil)

type MockCacher struct {
	GetFn    func(ctx context.Context, key *QueryKey) (*QueryItem, error)
	SetFn    func(ctx context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error
	DeleteFn func(ctx context.Context, key *QueryKey) error
	ResetFn  func(ctx context.Context) error
	CloseFn  func() error
}

func (m *MockCacher) Get(ctx context.Context, key *QueryKey) (*QueryItem, error) {
	if m.GetFn != nil {
		return m.GetFn(ctx, key)
	}
	return nil, nil
}

func (m *MockCacher) Set(ctx context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error {
	if m.SetFn != nil {
		return m.SetFn(ctx, key, item, lifetime)
	}
	return nil
}

func (m *MockCacher) Delete(ctx context.Context, key *QueryKey) error {
	if m.DeleteFn != nil {
		return m.DeleteFn(ctx, key)
	}
	return nil
}

func (m *MockCacher) Reset(ctx context.Context) error {
	if m.ResetFn != nil {
		return m.ResetFn(ctx)
	}
	return nil
}

func (m *MockCacher) Close() error {
	if m.CloseFn != nil {
		return m.CloseFn()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Unit test suites
// ---------------------------------------------------------------------------

var _ = Describe("QueryKey", func() {
	Describe("String()", func() {
		It("is consistent for the same key", func() {
			key := &QueryKey{SQL: "SELECT 1", Args: []any{42}}
			Expect(key.String()).To(Equal(key.String()))
		})

		It("differs for different SQL", func() {
			key1 := &QueryKey{SQL: "SELECT 1"}
			key2 := &QueryKey{SQL: "SELECT 2"}
			Expect(key1.String()).NotTo(Equal(key2.String()))
		})

		It("differs for different args", func() {
			key1 := &QueryKey{SQL: "SELECT $1", Args: []any{1}}
			key2 := &QueryKey{SQL: "SELECT $1", Args: []any{2}}
			Expect(key1.String()).NotTo(Equal(key2.String()))
		})

		It("handles nil key without panicking", func() {
			var key *QueryKey
			Expect(key.String()).To(Equal(""))
		})

		It("handles unhashable args without panicking", func() {
			key := &QueryKey{SQL: "SELECT $1", Args: []any{func() {}}}
			Expect(func() {
				s := key.String()
				Expect(s).NotTo(BeEmpty())
			}).NotTo(Panic())
		})
	})
})

var _ = Describe("ParseQueryOptions", func() {
	It("returns nil, nil when no annotations are present", func() {
		opts, err := ParseQueryOptions("SELECT 1")
		Expect(err).To(BeNil())
		Expect(opts).To(BeNil())
	})

	It("parses @cache-max-lifetime with seconds", func() {
		opts, err := ParseQueryOptions("SELECT 1 -- @cache-max-lifetime 30s")
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MaxLifetime).To(Equal(30 * time.Second))
	})

	It("parses @cache-max-lifetime with minutes", func() {
		opts, err := ParseQueryOptions("SELECT 1 -- @cache-max-lifetime 5m")
		Expect(err).To(BeNil())
		Expect(opts.MaxLifetime).To(Equal(5 * time.Minute))
	})

	It("parses @cache-max-lifetime with hours", func() {
		opts, err := ParseQueryOptions("SELECT 1 -- @cache-max-lifetime 2h")
		Expect(err).To(BeNil())
		Expect(opts.MaxLifetime).To(Equal(2 * time.Hour))
	})

	It("parses @cache-min-rows", func() {
		opts, err := ParseQueryOptions("-- @cache-min-rows 5\nSELECT 1")
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MinRows).To(Equal(5))
	})

	It("parses @cache-max-rows", func() {
		opts, err := ParseQueryOptions("-- @cache-max-rows 100\nSELECT 1")
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MaxRows).To(Equal(100))
	})

	It("parses combined directives", func() {
		query := "-- @cache-max-lifetime 1m @cache-min-rows 2 @cache-max-rows 50\nSELECT 1"
		opts, err := ParseQueryOptions(query)
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MaxLifetime).To(Equal(time.Minute))
		Expect(opts.MinRows).To(Equal(2))
		Expect(opts.MaxRows).To(Equal(50))
	})

	It("parses @cache-max-lifetime with days", func() {
		opts, err := ParseQueryOptions("SELECT 1 -- @cache-max-lifetime 30d")
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MaxLifetime).To(Equal(30 * 24 * time.Hour))
	})

	It("parses annotations inside block comments", func() {
		opts, err := ParseQueryOptions("/* @cache-max-lifetime 10s @cache-max-rows 50 */ SELECT 1")
		Expect(err).To(BeNil())
		Expect(opts).NotTo(BeNil())
		Expect(opts.MaxLifetime).To(Equal(10 * time.Second))
		Expect(opts.MaxRows).To(Equal(50))
	})

	It("ignores annotations inside SQL string literals and dollar-quoted strings", func() {
		opts, err := ParseQueryOptions("SELECT '-- @cache-max-lifetime 10s', $$-- @cache-max-rows 5$$")
		Expect(err).To(BeNil())
		Expect(opts).To(BeNil())
	})

	It("returns error for invalid lifetime value", func() {
		_, err := ParseQueryOptions("SELECT 1 -- @cache-max-lifetime 30x")
		Expect(err).NotTo(BeNil())
	})

	It("returns error for negative min-rows", func() {
		_, err := ParseQueryOptions("SELECT 1 -- @cache-min-rows -1")
		Expect(err).NotTo(BeNil())
	})
})

var _ = Describe("QueryItem", func() {
	It("roundtrips via MarshalBinary/UnmarshalBinary", func() {
		original := &QueryItem{
			CommandTag: "SELECT 2",
			Fields: []pgconn.FieldDescription{
				{Name: "id", DataTypeOID: 23},
				{Name: "name", DataTypeOID: 25},
			},
			Rows: [][][]byte{
				{[]byte("1"), []byte("alice")},
				{[]byte("2"), []byte("bob")},
			},
		}

		data, err := original.MarshalBinary()
		Expect(err).To(BeNil())
		Expect(data).NotTo(BeEmpty())

		decoded := &QueryItem{}
		Expect(decoded.UnmarshalBinary(data)).To(Succeed())
		Expect(decoded.CommandTag).To(Equal(original.CommandTag))
		Expect(decoded.Fields).To(HaveLen(2))
		Expect(decoded.Rows).To(HaveLen(2))
		Expect(decoded.Rows[0][0]).To(Equal(original.Rows[0][0]))
		Expect(decoded.Rows[1][1]).To(Equal(original.Rows[1][1]))
	})
})

var _ = Describe("MemoryQueryCacher", func() {
	var (
		ctx    context.Context
		cacher *MemoryQueryCacher
		key    *QueryKey
		item   *QueryItem
	)

	BeforeEach(func() {
		ctx = context.Background()
		var err error
		cacher, err = NewMemoryQueryCacher(
			WithMemoryMaxCost(1<<20),
			WithMemoryNumCounters(1e4),
			WithMemoryBufferItems(64),
			nil,
		)
		Expect(err).NotTo(HaveOccurred())
		key = &QueryKey{SQL: "SELECT 1", Args: nil}
		item = &QueryItem{
			CommandTag: "SELECT 1",
			Fields:     []pgconn.FieldDescription{{Name: "n", DataTypeOID: 25}},
			Rows:       [][][]byte{{[]byte("hello")}},
		}
	})

	AfterEach(func() {
		Expect(cacher.Close()).To(Succeed())
	})

	It("returns nil for missing key", func() {
		result, err := cacher.Get(ctx, key)
		Expect(err).To(BeNil())
		Expect(result).To(BeNil())
	})

	It("returns item after Set and Wait", func() {
		Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())
		cacher.cache.Wait()
		result, err := cacher.Get(ctx, key)
		Expect(err).To(BeNil())
		Expect(result).NotTo(BeNil())
		Expect(result.CommandTag).To(Equal(item.CommandTag))
	})

	It("removes a single item via Delete", func() {
		Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())
		cacher.cache.Wait()
		Expect(cacher.Delete(ctx, key)).To(Succeed())
		cacher.cache.Wait()
		result, err := cacher.Get(ctx, key)
		Expect(err).To(BeNil())
		Expect(result).To(BeNil())
	})

	It("returns nil after Reset", func() {
		Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())
		cacher.cache.Wait()
		Expect(cacher.Reset(ctx)).To(Succeed())
		result, err := cacher.Get(ctx, key)
		Expect(err).To(BeNil())
		Expect(result).To(BeNil())
	})
})

var _ = Describe("Querier.set()", func() {
	var (
		ctx       context.Context
		querier   *Querier
		key       *QueryKey
		item      *QueryItem
		setCalled bool
	)

	BeforeEach(func() {
		ctx = context.Background()
		setCalled = false
		key = &QueryKey{SQL: "SELECT 1"}
		item = &QueryItem{
			Rows: [][][]byte{{[]byte("val")}},
		}
		querier = New(nil, WithCacher(&MockCacher{
			SetFn: func(_ context.Context, _ *QueryKey, _ *QueryItem, _ time.Duration) error {
				setCalled = true
				return nil
			},
		}))
	})

	It("skips cache when MaxLifetime is 0", func() {
		opts := &QueryOptions{MaxLifetime: 0}
		Expect(querier.set(ctx, key, item, opts)).To(Succeed())
		Expect(setCalled).To(BeFalse())
	})

	It("skips cache when MinRows constraint is not met", func() {
		item.Rows = [][][]byte{} // 0 rows
		opts := &QueryOptions{MaxLifetime: time.Minute, MinRows: 5}
		Expect(querier.set(ctx, key, item, opts)).To(Succeed())
		Expect(setCalled).To(BeFalse())
	})

	It("skips cache when MaxRows constraint is exceeded", func() {
		item.Rows = [][][]byte{
			{[]byte("a")}, {[]byte("b")}, {[]byte("c")},
		}
		opts := &QueryOptions{MaxLifetime: time.Minute, MaxRows: 2}
		Expect(querier.set(ctx, key, item, opts)).To(Succeed())
		Expect(setCalled).To(BeFalse())
	})

	It("calls Cacher.Set on happy path", func() {
		opts := &QueryOptions{MaxLifetime: time.Minute}
		Expect(querier.set(ctx, key, item, opts)).To(Succeed())
		Expect(setCalled).To(BeTrue())
	})

	It("calls Cacher.Set when row count satisfies both constraints", func() {
		item.Rows = [][][]byte{
			{[]byte("a")}, {[]byte("b")}, {[]byte("c")},
		}
		opts := &QueryOptions{MaxLifetime: time.Minute, MinRows: 2, MaxRows: 5}
		Expect(querier.set(ctx, key, item, opts)).To(Succeed())
		Expect(setCalled).To(BeTrue())
	})
})

var _ = Describe("Row", func() {
	Describe("Scan()", func() {
		It("scans values from pre-populated item", func() {
			item := &QueryItem{
				Fields: []pgconn.FieldDescription{
					{Name: "name", DataTypeOID: 25, Format: 0},
				},
				Rows: [][][]byte{
					{[]byte("hello")},
				},
			}
			row := &Row{item: item, registry: pgtype.NewMap()}
			var name string
			Expect(row.Scan(&name)).To(Succeed())
			Expect(name).To(Equal("hello"))
		})

		It("returns pgx.ErrNoRows when item has no rows", func() {
			item := &QueryItem{Rows: [][][]byte{}}
			row := &Row{item: item, registry: pgtype.NewMap()}
			Expect(row.Scan()).To(Equal(pgx.ErrNoRows))
		})
	})
})

var _ = Describe("Rows", func() {
	var (
		item *QueryItem
		rows *Rows
	)

	BeforeEach(func() {
		item = &QueryItem{
			CommandTag: "SELECT 2",
			Fields: []pgconn.FieldDescription{
				{Name: "val", DataTypeOID: 25, Format: 0},
			},
			Rows: [][][]byte{
				{[]byte("a")},
				{[]byte("b")},
			},
		}
		rows = &Rows{item: item, index: -1, registry: pgtype.NewMap()}
	})

	It("Next advances through rows", func() {
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeFalse())
	})

	It("Scan returns values at current position", func() {
		rows.Next()
		var val string
		Expect(rows.Scan(&val)).To(Succeed())
		Expect(val).To(Equal("a"))
	})

	It("Values returns current row values", func() {
		rows.Next()
		values, err := rows.Values()
		Expect(err).To(BeNil())
		Expect(values).To(HaveLen(1))
	})

	It("RawValues returns raw bytes", func() {
		rows.Next()
		raw := rows.RawValues()
		Expect(raw).To(HaveLen(1))
		Expect(raw[0]).To(Equal([]byte("a")))
	})

	It("CommandTag returns item command tag", func() {
		Expect(rows.CommandTag().String()).To(Equal("SELECT 2"))
	})

	It("FieldDescriptions returns item fields", func() {
		Expect(rows.FieldDescriptions()).To(HaveLen(1))
		Expect(rows.FieldDescriptions()[0].Name).To(Equal("val"))
	})

	It("Close is a no-op", func() {
		Expect(func() { rows.Close() }).NotTo(Panic())
	})

	It("Err returns nil", func() {
		Expect(rows.Err()).To(BeNil())
	})

	It("Scan returns error before Next and pgx.ErrNoRows after exhaustion", func() {
		var val string
		Expect(rows.Scan(&val)).To(HaveOccurred())
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeFalse())
		Expect(rows.Scan(&val)).To(Equal(pgx.ErrNoRows))
	})

	It("Values returns error before Next and pgx.ErrNoRows after exhaustion", func() {
		_, err := rows.Values()
		Expect(err).To(HaveOccurred())
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeTrue())
		Expect(rows.Next()).To(BeFalse())
		_, err = rows.Values()
		Expect(err).To(Equal(pgx.ErrNoRows))
	})

	It("TypeMap returns the registry", func() {
		Expect(rows.TypeMap()).To(BeIdenticalTo(rows.registry))
	})
})

var _ = Describe("RowError", func() {
	Describe("Scan()", func() {
		It("returns the wrapped error", func() {
			sentinel := errors.New("test error")
			re := &RowError{err: sentinel}
			Expect(re.Scan()).To(Equal(sentinel))
		})
	})
})

var _ = Describe("RowsError", func() {
	var (
		re       *RowsError
		sentinel = errors.New("rows error")
	)

	BeforeEach(func() {
		re = &RowsError{err: sentinel}
	})

	It("Err returns the error", func() {
		Expect(re.Err()).To(Equal(sentinel))
	})

	It("Next returns false", func() {
		Expect(re.Next()).To(BeFalse())
	})

	It("Scan returns the error", func() {
		Expect(re.Scan()).To(Equal(sentinel))
	})

	It("Values returns error", func() {
		_, err := re.Values()
		Expect(err).To(Equal(sentinel))
	})

	It("RawValues returns nil", func() {
		Expect(re.RawValues()).To(BeNil())
	})

	It("FieldDescriptions returns nil", func() {
		Expect(re.FieldDescriptions()).To(BeNil())
	})

	It("CommandTag returns empty", func() {
		Expect(re.CommandTag()).To(Equal(pgconn.CommandTag{}))
	})

	It("Close does nothing", func() {
		Expect(func() { re.Close() }).NotTo(Panic())
	})

	It("TypeMap returns nil", func() {
		Expect(re.TypeMap()).To(BeNil())
	})
})

var _ = Describe("RowScanner", func() {
	Describe("Scan()", func() {
		It("delegates to pgx.ScanRow", func() {
			scanner := &RowScanner{
				registry: pgtype.NewMap(),
				row:      [][]byte{[]byte("hello")},
				fields: []pgconn.FieldDescription{
					{Name: "name", DataTypeOID: 25, Format: 0},
				},
			}
			var name string
			Expect(scanner.Scan(&name)).To(Succeed())
			Expect(name).To(Equal("hello"))
		})
	})
})

var _ = Describe("RowsRecorder", func() {
	It("records rows via Next and appends to item", func() {
		callCount := 0
		rawData := [][]byte{[]byte("row1")}

		mockRows := &MockRows{
			NextFn: func() bool {
				callCount++
				return callCount <= 2
			},
			RawValuesFn: func() [][]byte {
				return rawData
			},
			ErrFn: func() error { return nil },
			CommandTagFn: func() pgconn.CommandTag {
				return pgconn.NewCommandTag("SELECT 2")
			},
			FieldDescriptionsFn: func() []pgconn.FieldDescription {
				return []pgconn.FieldDescription{{Name: "v", DataTypeOID: 25}}
			},
			CloseFn: func() {},
		}

		item := &QueryItem{}
		recorder := &RowsRecorder{
			rows:  mockRows,
			item:  item,
			cache: func(i *QueryItem) error { return nil },
		}

		Expect(recorder.Next()).To(BeTrue())
		Expect(recorder.Next()).To(BeTrue())
		Expect(recorder.Next()).To(BeFalse())
		Expect(item.Rows).To(HaveLen(2))
	})

	It("caches item on Close when exhausted and no error", func() {
		var cached *QueryItem
		fields := []pgconn.FieldDescription{{Name: "v", DataTypeOID: 25}}
		cmdTag := pgconn.NewCommandTag("SELECT 1")

		mockRows := &MockRows{
			NextFn:              func() bool { return false },
			ErrFn:               func() error { return nil },
			CommandTagFn:        func() pgconn.CommandTag { return cmdTag },
			FieldDescriptionsFn: func() []pgconn.FieldDescription { return fields },
			CloseFn:             func() {},
		}

		recorder := &RowsRecorder{
			rows: mockRows,
			item: &QueryItem{},
			cache: func(i *QueryItem) error {
				cached = i
				return nil
			},
		}
		Expect(recorder.Next()).To(BeFalse())
		recorder.Close()
		recorder.Close() // idempotent

		Expect(cached).NotTo(BeNil())
		Expect(cached.CommandTag).To(Equal("SELECT 1"))
		Expect(cached.Fields).To(HaveLen(1))
	})

	It("does not cache partial result when closed before exhausting Next", func() {
		cacheCalled := false
		mockRows := &MockRows{
			NextFn:  func() bool { return true },
			ErrFn:   func() error { return nil },
			CloseFn: func() {},
		}

		recorder := &RowsRecorder{
			rows: mockRows,
			item: &QueryItem{},
			cache: func(i *QueryItem) error {
				cacheCalled = true
				return nil
			},
		}
		Expect(recorder.Next()).To(BeTrue())
		recorder.Close()

		Expect(cacheCalled).To(BeFalse())
	})

	It("does not fail caller Err() when cache write returns an error", func() {
		mockRows := &MockRows{
			NextFn:  func() bool { return false },
			ErrFn:   func() error { return nil },
			CloseFn: func() {},
		}

		recorder := &RowsRecorder{
			rows: mockRows,
			item: &QueryItem{},
			cache: func(i *QueryItem) error {
				return errors.New("cache backend unavailable")
			},
		}
		Expect(recorder.Next()).To(BeFalse())
		recorder.Close()
		Expect(recorder.Err()).To(BeNil())
	})

	It("propagates Err from underlying rows", func() {
		sentinel := errors.New("underlying error")
		mockRows := &MockRows{
			ErrFn: func() error { return sentinel },
		}
		recorder := &RowsRecorder{
			rows:  mockRows,
			item:  &QueryItem{},
			cache: func(i *QueryItem) error { return nil },
		}
		Expect(recorder.Err()).To(Equal(sentinel))
	})

	It("TypeMap delegates to underlying rows", func() {
		registry := pgtype.NewMap()
		mockRows := &MockRows{
			TypeMapFn: func() *pgtype.Map { return registry },
		}
		recorder := &RowsRecorder{
			rows:  mockRows,
			item:  &QueryItem{},
			cache: func(i *QueryItem) error { return nil },
		}
		Expect(recorder.TypeMap()).To(BeIdenticalTo(registry))
	})
})

var _ = Describe("RowRecorder", func() {
	Describe("Scan()", func() {
		It("records a row and calls cache func", func() {
			var cached *QueryItem
			fields := []pgconn.FieldDescription{{Name: "n", DataTypeOID: 25}}
			callCount := 0

			mockRows := &MockRows{
				ErrFn: func() error { return nil },
				NextFn: func() bool {
					callCount++
					return callCount == 1
				},
				RawValuesFn: func() [][]byte {
					return [][]byte{[]byte("hello")}
				},
				CommandTagFn: func() pgconn.CommandTag {
					return pgconn.NewCommandTag("SELECT 1")
				},
				FieldDescriptionsFn: func() []pgconn.FieldDescription { return fields },
				ScanFn:              func(dest ...any) error { return nil },
				CloseFn:             func() {},
			}

			result := &QueryItem{}
			recorder := &RowRecorder{
				rows:   mockRows,
				result: result,
				cache: func(i *QueryItem) error {
					cached = i
					return nil
				},
			}

			var dest string
			Expect(recorder.Scan(&dest)).To(Succeed())
			Expect(cached).NotTo(BeNil())
			Expect(cached.Rows).To(HaveLen(1))
		})

		It("returns ErrNoRows when no rows", func() {
			mockRows := &MockRows{
				ErrFn:   func() error { return nil },
				NextFn:  func() bool { return false },
				CloseFn: func() {},
			}
			recorder := &RowRecorder{
				rows:   mockRows,
				result: &QueryItem{},
				cache:  func(i *QueryItem) error { return nil },
			}
			Expect(recorder.Scan()).To(Equal(pgx.ErrNoRows))
		})

		It("does not fail Scan when cache write returns an error", func() {
			callCount := 0
			mockRows := &MockRows{
				ErrFn: func() error { return nil },
				NextFn: func() bool {
					callCount++
					return callCount == 1
				},
				RawValuesFn: func() [][]byte { return [][]byte{[]byte("hello")} },
				ScanFn:      func(dest ...any) error { return nil },
				CloseFn:     func() {},
			}
			recorder := &RowRecorder{
				rows:   mockRows,
				result: &QueryItem{},
				cache:  func(i *QueryItem) error { return errors.New("cache write failed") },
			}
			var dest string
			Expect(recorder.Scan(&dest)).To(Succeed())
		})
	})
})

var _ = Describe("BatchQuerier", func() {
	var (
		bq    *BatchQuerier
		items []*QueryItem
	)

	BeforeEach(func() {
		items = []*QueryItem{
			{CommandTag: "SELECT 1", Rows: [][][]byte{{[]byte("a")}}},
			{CommandTag: "SELECT 1", Rows: [][][]byte{{[]byte("b")}}},
		}
		bq = &BatchQuerier{
			registry: pgtype.NewMap(),
			batch:    items,
		}
	})

	It("Query consumes items in order", func() {
		rows1, err := bq.Query()
		Expect(err).To(BeNil())
		Expect(rows1).NotTo(BeNil())

		rows2, err := bq.Query()
		Expect(err).To(BeNil())
		Expect(rows2).NotTo(BeNil())
	})

	It("Tx returns nil", func() {
		Expect(bq.Tx()).To(BeNil())
	})

	It("Query returns io.EOF at end", func() {
		bq.Query()
		bq.Query()
		_, err := bq.Query()
		Expect(err).To(Equal(io.EOF))
	})

	It("Exec consumes items in order", func() {
		tag, err := bq.Exec()
		Expect(err).To(BeNil())
		Expect(tag.String()).To(Equal("SELECT 1"))
	})

	It("Exec returns io.EOF at end", func() {
		bq.Exec()
		bq.Exec()
		_, err := bq.Exec()
		Expect(err).To(Equal(io.EOF))
	})

	It("QueryRow consumes items in order", func() {
		row := bq.QueryRow()
		Expect(row).NotTo(BeNil())
	})

	It("QueryRow returns error row at end", func() {
		bq.QueryRow()
		bq.QueryRow()
		row := bq.QueryRow()
		Expect(row.Scan()).To(Equal(io.EOF))
	})
})

var _ = Describe("BatchRecorder", func() {
	newMockRows := func() *MockRows {
		return &MockRows{
			NextFn:  func() bool { return false },
			ErrFn:   func() error { return nil },
			CommandTagFn: func() pgconn.CommandTag {
				return pgconn.NewCommandTag("SELECT 0")
			},
			FieldDescriptionsFn: func() []pgconn.FieldDescription { return nil },
			CloseFn:             func() {},
		}
	}

	It("Query increments index and passes index to cache func", func() {
		mockBatch := &MockBatchResults{
			QueryFn: func() (pgx.Rows, error) {
				return newMockRows(), nil
			},
		}

		var cacheIndices []int
		recorder := &BatchRecorder{
			batch: mockBatch,
			cache: func(index int, item *QueryItem) error {
				cacheIndices = append(cacheIndices, index)
				return nil
			},
		}

		rows1, err := recorder.Query()
		Expect(err).To(BeNil())
		for rows1.Next() {
		}
		rows1.(*RowsRecorder).Close()

		rows2, err := recorder.Query()
		Expect(err).To(BeNil())
		for rows2.Next() {
		}
		rows2.(*RowsRecorder).Close()

		Expect(cacheIndices).To(Equal([]int{0, 1}))
		Expect(recorder.index).To(Equal(2))
	})

	It("Tx delegates to the wrapped batch results", func() {
		tx := &QuerierTx{}
		recorder := &BatchRecorder{
			batch: &MockBatchResults{TxFn: func() pgx.Tx { return tx }},
			cache: func(int, *QueryItem) error { return nil },
		}
		Expect(recorder.Tx()).To(BeIdenticalTo(tx))

		recorder.batch = &MockBatchResults{}
		Expect(recorder.Tx()).To(BeNil())
	})

	It("Exec delegates and increments index", func() {
		mockBatch := &MockBatchResults{
			ExecFn: func() (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		recorder := &BatchRecorder{
			batch: mockBatch,
			cache: func(int, *QueryItem) error { return nil },
		}

		tag, err := recorder.Exec()
		Expect(err).To(BeNil())
		Expect(tag.String()).To(Equal("UPDATE 1"))
		Expect(recorder.index).To(Equal(1))
	})

	It("QueryRow increments index and wraps in RowRecorder", func() {
		mockBatch := &MockBatchResults{
			QueryFn: func() (pgx.Rows, error) {
				return newMockRows(), nil
			},
		}

		recorder := &BatchRecorder{
			batch: mockBatch,
			cache: func(int, *QueryItem) error { return nil },
		}

		row := recorder.QueryRow()
		Expect(row).To(BeAssignableToTypeOf(&RowRecorder{}))
		Expect(recorder.index).To(Equal(1))
	})

	It("increments index even when underlying Query fails", func() {
		mockBatch := &MockBatchResults{
			QueryFn: func() (pgx.Rows, error) {
				return nil, errors.New("query failed")
			},
		}
		recorder := &BatchRecorder{
			batch: mockBatch,
			cache: func(int, *QueryItem) error { return nil },
		}
		_, err := recorder.Query()
		Expect(err).To(HaveOccurred())
		Expect(recorder.index).To(Equal(1))
	})
})

type stubQueryable struct {
	execCalls int
}

func (s *stubQueryable) Begin(context.Context) (pgx.Tx, error) { return nil, nil }
func (s *stubQueryable) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	s.execCalls++
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (s *stubQueryable) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &MockRows{}, nil
}
func (s *stubQueryable) QueryRow(context.Context, string, ...any) pgx.Row {
	return &RowError{}
}
func (s *stubQueryable) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	return &MockBatchResults{}
}
func (s *stubQueryable) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

var _ = Describe("Querier safety and P0 guarantees", func() {
	It("returns error on nil receiver or nil underlying Querier", func() {
		var nilQ *Querier
		_, err := nilQ.Query(context.Background(), "SELECT 1")
		Expect(err).To(HaveOccurred())
		_, err = nilQ.Exec(context.Background(), "UPDATE t SET x = 1")
		Expect(err).To(HaveOccurred())
		Expect(nilQ.QueryRow(context.Background(), "SELECT 1").Scan()).To(HaveOccurred())
		Expect(func() { nilQ.Close() }).NotTo(Panic())

		emptyQ := &Querier{}
		_, err = emptyQ.Begin(context.Background())
		Expect(err).To(HaveOccurred())
		_, err = emptyQ.CopyFrom(context.Background(), pgx.Identifier{"t"}, nil, nil)
		Expect(err).To(HaveOccurred())
		Expect(emptyQ.SendBatch(context.Background(), &pgx.Batch{}).Close()).To(HaveOccurred())
	})

	It("Exec never consults cache", func() {
		getCalled := false
		stub := &stubQueryable{}
		q := New(stub, WithCacher(&MockCacher{
			GetFn: func(context.Context, *QueryKey) (*QueryItem, error) {
				getCalled = true
				return &QueryItem{CommandTag: "CACHED 1"}, nil
			},
		}))
		tag, err := q.Exec(context.Background(), "UPDATE t SET x = 1")
		Expect(err).To(Succeed())
		Expect(tag.String()).To(Equal("UPDATE 1"))
		Expect(getCalled).To(BeFalse())
		Expect(stub.execCalls).To(Equal(1))
	})

	It("surfaces ParseQueryOptions errors from Query and QueryRow", func() {
		q := New(&stubQueryable{}, WithCacher(&MockCacher{}))
		_, err := q.Query(context.Background(), "SELECT 1 -- @cache-max-lifetime bad")
		Expect(err).To(HaveOccurred())

		err = q.QueryRow(context.Background(), "SELECT 1 -- @cache-max-lifetime bad").Scan()
		Expect(err).To(HaveOccurred())
	})

	It("respects filters (IgnoreSQLContains, Accept, Ignore)", func() {
		getCalled := false
		q := New(
			&stubQueryable{},
			nil,
			WithCacher(&MockCacher{
				GetFn: func(context.Context, *QueryKey) (*QueryItem, error) {
					getCalled = true
					return nil, nil
				},
			}),
			WithMaxLifetime(time.Minute),
			WithMinRows(0),
			WithMaxRows(100),
			IgnoreSQLContains("pg_catalog", ""),
		)
		rows, err := q.Query(context.Background(), "SELECT * FROM pg_catalog.pg_tables")
		Expect(err).To(Succeed())
		rows.Close()
		Expect(getCalled).To(BeFalse())

		q2 := New(
			&stubQueryable{},
			WithCacher(&MockCacher{
				GetFn: func(context.Context, *QueryKey) (*QueryItem, error) {
					getCalled = true
					return nil, nil
				},
			}),
			WithMaxLifetime(time.Minute),
			Accept(func(_ context.Context, ev Event) bool { return ev.SQL == "SELECT 1" }),
			Ignore(func(_ context.Context, ev Event) bool { return false }),
		)
		rows2, err := q2.Query(context.Background(), "SELECT 1")
		Expect(err).To(Succeed())
		rows2.Close()
		Expect(getCalled).To(BeTrue())
	})

	It("invokes WithErrorHandler on cache write failure without failing query", func() {
		var handledErr error
		q := New(
			&stubQueryable{},
			WithCacher(&MockCacher{
				SetFn: func(context.Context, *QueryKey, *QueryItem, time.Duration) error {
					return errors.New("cache down")
				},
			}),
			WithMaxLifetime(time.Minute),
			WithErrorHandler(func(_ context.Context, err error) {
				handledErr = err
			}),
		)
		rows, err := q.Query(context.Background(), "SELECT 1")
		Expect(err).To(Succeed())
		for rows.Next() {
		}
		rows.Close()
		Expect(rows.Err()).To(BeNil())
		Expect(handledErr).To(MatchError("cache down"))
	})

	It("MemoryQueryCacher.Close does not panic", func() {
		c, err := NewMemoryQueryCacher()
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Close()).To(Succeed())
		var nilC *MemoryQueryCacher
		Expect(nilC.Close()).To(Succeed())
		Expect(nilC.Delete(context.Background(), &QueryKey{SQL: "SELECT 1"})).To(Succeed())
		Expect(nilC.Reset(context.Background())).To(Succeed())
		Expect(nilC.Set(context.Background(), &QueryKey{SQL: "SELECT 1"}, &QueryItem{}, time.Minute)).To(Succeed())
		item, err := nilC.Get(context.Background(), &QueryKey{SQL: "SELECT 1"})
		Expect(err).To(BeNil())
		Expect(item).To(BeNil())
	})
})

type mockTx struct {
	commitCalled   bool
	rollbackCalled bool
	prepareCalled  bool
}

func (m *mockTx) Begin(context.Context) (pgx.Tx, error) { return m, nil }
func (m *mockTx) Commit(context.Context) error {
	m.commitCalled = true
	return nil
}
func (m *mockTx) Rollback(context.Context) error {
	m.rollbackCalled = true
	return nil
}
func (m *mockTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 3, nil
}
func (m *mockTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	return &MockBatchResults{}
}
func (m *mockTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }
func (m *mockTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	m.prepareCalled = true
	return &pgconn.StatementDescription{Name: "stmt"}, nil
}
func (m *mockTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("INSERT 1"), nil
}
func (m *mockTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &MockRows{}, nil
}
func (m *mockTx) QueryRow(context.Context, string, ...any) pgx.Row {
	return &RowError{}
}
func (m *mockTx) Conn() *pgx.Conn { return nil }

type mockPoolQueryable struct {
	stubQueryable
	tx         pgx.Tx
	beginErr   error
	queryRows  pgx.Rows
	queryErr   error
	batchRes   pgx.BatchResults
	poolClosed bool
}

func (m *mockPoolQueryable) Close() { m.poolClosed = true }
func (m *mockPoolQueryable) Begin(context.Context) (pgx.Tx, error) {
	if m.beginErr != nil {
		return nil, m.beginErr
	}
	return m.tx, nil
}
func (m *mockPoolQueryable) Query(context.Context, string, ...any) (pgx.Rows, error) {
	if m.queryErr != nil {
		return nil, m.queryErr
	}
	if m.queryRows != nil {
		return m.queryRows, nil
	}
	return &MockRows{}, nil
}
func (m *mockPoolQueryable) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	if m.batchRes != nil {
		return m.batchRes
	}
	return &MockBatchResults{}
}

var _ = Describe("Querier, QuerierTx, SendBatch, and Options unit coverage", func() {
	ctx := context.Background()

	It("covers WithOptions, WithTypeMap, Ignore(nil), and IgnoreSQLContains empty", func() {
		customMap := pgtype.NewMap()
		opts := &QueryOptions{MaxLifetime: 10 * time.Second, MinRows: 1, MaxRows: 5}
		item := &QueryItem{
			CommandTag: "SELECT 1",
			Fields:     []pgconn.FieldDescription{{Name: "v", DataTypeOID: 25, Format: 0}},
			Rows:       [][][]byte{{[]byte("ok")}},
		}
		q := New(
			&mockPoolQueryable{},
			WithOptions(opts),
			WithTypeMap(customMap),
			WithCacher(&MockCacher{
				GetFn: func(context.Context, *QueryKey) (*QueryItem, error) { return item, nil },
			}),
			Ignore(nil),
			IgnoreSQLContains("", ""),
		)
		// Mutating caller's opts must not affect Querier.
		opts.MaxLifetime = 0

		rows, err := q.Query(ctx, "SELECT 'ok'")
		Expect(err).To(Succeed())
		Expect(rows.TypeMap()).To(BeIdenticalTo(customMap))
		Expect(rows.Conn()).To(BeNil())
		Expect(rows.RawValues()).To(BeNil())
		rows.Close()

		// WithOptions(nil) clears default options.
		qNil := New(&mockPoolQueryable{}, WithOptions(nil))
		Expect(qNil.cfg().options).To(BeNil())
	})

	It("covers Querier.Begin, Close, CopyFrom, and QuerierTx delegation", func() {
		tx := &mockTx{}
		pool := &mockPoolQueryable{tx: tx}
		q := New(pool, WithCacher(&MockCacher{}), WithMaxLifetime(time.Minute))

		n, err := q.CopyFrom(ctx, pgx.Identifier{"t"}, []string{"a"}, nil)
		Expect(err).To(Succeed())
		Expect(n).To(Equal(int64(0)))

		qtx, err := q.Begin(ctx)
		Expect(err).To(Succeed())

		nested, err := qtx.Begin(ctx)
		Expect(err).To(Succeed())
		Expect(nested).NotTo(BeNil())

		tag, err := qtx.Exec(ctx, "INSERT INTO t VALUES (1)")
		Expect(err).To(Succeed())
		Expect(tag.String()).To(Equal("INSERT 1"))

		copied, err := qtx.CopyFrom(ctx, pgx.Identifier{"t"}, []string{"a"}, nil)
		Expect(err).To(Succeed())
		Expect(copied).To(Equal(int64(3)))

		Expect(qtx.Conn()).To(BeNil())
		_ = qtx.LargeObjects()

		desc, err := qtx.Prepare(ctx, "s", "SELECT 1")
		Expect(err).To(Succeed())
		Expect(desc.Name).To(Equal("stmt"))
		Expect(tx.prepareCalled).To(BeTrue())

		rows, err := qtx.Query(ctx, "SELECT 1")
		Expect(err).To(Succeed())
		rows.Close()

		_ = qtx.QueryRow(ctx, "SELECT 1")
		_ = qtx.SendBatch(ctx, &pgx.Batch{})

		Expect(qtx.Commit(ctx)).To(Succeed())
		Expect(tx.commitCalled).To(BeTrue())
		Expect(qtx.Rollback(ctx)).To(Succeed())
		Expect(tx.rollbackCalled).To(BeTrue())

		q.Close()
		Expect(pool.poolClosed).To(BeTrue())

		pool.beginErr = errors.New("begin boom")
		_, err = q.Begin(ctx)
		Expect(err).To(MatchError("begin boom"))
	})

	It("covers Querier.QueryRow hit, miss, error, and bypass paths", func() {
		hitItem := &QueryItem{
			Fields: []pgconn.FieldDescription{{Name: "v", DataTypeOID: 25, Format: 0}},
			Rows:   [][][]byte{{[]byte("cached-row")}},
		}

		// Cache hit
		qHit := New(&mockPoolQueryable{}, WithMaxLifetime(time.Minute), WithCacher(&MockCacher{
			GetFn: func(context.Context, *QueryKey) (*QueryItem, error) { return hitItem, nil },
		}))
		var val string
		Expect(qHit.QueryRow(ctx, "SELECT 'cached-row'").Scan(&val)).To(Succeed())
		Expect(val).To(Equal("cached-row"))

		// Cache Get error
		qGetErr := New(&mockPoolQueryable{}, WithMaxLifetime(time.Minute), WithCacher(&MockCacher{
			GetFn: func(context.Context, *QueryKey) (*QueryItem, error) { return nil, errors.New("get fail") },
		}))
		Expect(qGetErr.QueryRow(ctx, "SELECT 1").Scan(&val)).To(MatchError("get fail"))

		// Bypass when uncacheable (no options)
		qBypass := New(&mockPoolQueryable{}, WithCacher(&MockCacher{}))
		Expect(qBypass.QueryRow(ctx, "SELECT 1").Scan(&val)).To(Succeed())

		// Cache miss -> records and caches on Scan
		var cached *QueryItem
		called := 0
		qMiss := New(
			&mockPoolQueryable{
				queryRows: &MockRows{
					NextFn:      func() bool { called++; return called == 1 },
					RawValuesFn: func() [][]byte { return [][]byte{[]byte("fresh")} },
					ScanFn:      func(dest ...any) error { return nil },
				},
			},
			WithMaxLifetime(time.Minute),
			WithCacher(&MockCacher{
				SetFn: func(_ context.Context, _ *QueryKey, item *QueryItem, _ time.Duration) error {
					cached = item
					return nil
				},
			}),
		)
		Expect(qMiss.QueryRow(ctx, "SELECT 'fresh'").Scan(&val)).To(Succeed())
		Expect(cached).NotTo(BeNil())

		// Underlying Query error on miss
		qQueryErr := New(
			&mockPoolQueryable{queryErr: errors.New("db fail")},
			WithMaxLifetime(time.Minute),
			WithCacher(&MockCacher{}),
		)
		Expect(qQueryErr.QueryRow(ctx, "SELECT 1").Scan(&val)).To(MatchError("db fail"))
	})

	It("covers Querier.SendBatch hit, miss, filter bypass, and BatchError", func() {
		item := &QueryItem{
			CommandTag: "SELECT 1",
			Fields:     []pgconn.FieldDescription{{Name: "v", DataTypeOID: 25, Format: 0}},
			Rows:       [][][]byte{{[]byte("a")}},
		}

		// Empty batch delegates directly
		q := New(&mockPoolQueryable{}, WithMaxLifetime(time.Minute), WithCacher(&MockCacher{
			GetFn: func(context.Context, *QueryKey) (*QueryItem, error) { return item, nil },
		}))
		Expect(q.SendBatch(ctx, &pgx.Batch{}).Close()).To(Succeed())

		// Full cache hit -> BatchQuerier
		batch := &pgx.Batch{}
		batch.Queue("SELECT 'a'")
		br := q.SendBatch(ctx, batch)
		Expect(br).To(BeAssignableToTypeOf(&BatchQuerier{}))
		Expect(br.Close()).To(Succeed())

		// Cache miss -> BatchRecorder records and caches
		var setCount int
		qMiss := New(
			&mockPoolQueryable{
				batchRes: &MockBatchResults{
					QueryFn: func() (pgx.Rows, error) {
						return &MockRows{NextFn: func() bool { return false }}, nil
					},
				},
			},
			WithMaxLifetime(time.Minute),
			WithCacher(&MockCacher{
				SetFn: func(context.Context, *QueryKey, *QueryItem, time.Duration) error {
					setCount++
					return nil
				},
			}),
		)
		brMiss := qMiss.SendBatch(ctx, batch)
		rows, err := brMiss.Query()
		Expect(err).To(Succeed())
		for rows.Next() {
		}
		rows.Close()
		Expect(brMiss.Close()).To(Succeed())
		Expect(setCount).To(Equal(1))

		// Get error -> refreshes
		qErr := New(&mockPoolQueryable{}, WithMaxLifetime(time.Minute), WithCacher(&MockCacher{
			GetFn: func(context.Context, *QueryKey) (*QueryItem, error) { return nil, errors.New("boom") },
		}))
		Expect(qErr.SendBatch(ctx, batch)).To(BeAssignableToTypeOf(&BatchRecorder{}))

		// Filtered query in batch -> refreshes
		qFiltered := New(&mockPoolQueryable{}, WithMaxLifetime(time.Minute), WithCacher(&MockCacher{}), IgnoreSQLContains("SELECT"))
		Expect(qFiltered.SendBatch(ctx, batch)).To(BeAssignableToTypeOf(&BatchRecorder{}))

		// BatchError methods
		be := &BatchError{err: errors.New("batch err")}
		_, err = be.Exec()
		Expect(err).To(MatchError("batch err"))
		_, err = be.Query()
		Expect(err).To(MatchError("batch err"))
		Expect(be.QueryRow().Scan()).To(MatchError("batch err"))
		Expect(be.Close()).To(MatchError("batch err"))
		Expect(be.Tx()).To(BeNil())
	})

	It("covers RowsRecorder delegation and extractSQLComments edge cases", func() {
		rec := &RowsRecorder{
			rows: &MockRows{
				CommandTagFn:        func() pgconn.CommandTag { return pgconn.NewCommandTag("SELECT 1") },
				FieldDescriptionsFn: func() []pgconn.FieldDescription { return []pgconn.FieldDescription{{Name: "a"}} },
				RawValuesFn:         func() [][]byte { return [][]byte{[]byte("x")} },
				ScanFn:              func(...any) error { return nil },
				ValuesFn:            func() ([]any, error) { return []any{"x"}, nil },
			},
			item: &QueryItem{},
		}
		Expect(rec.Conn()).To(BeNil())
		Expect(rec.CommandTag().String()).To(Equal("SELECT 1"))
		Expect(rec.FieldDescriptions()).To(HaveLen(1))
		Expect(rec.RawValues()).To(HaveLen(1))
		Expect(rec.Scan()).To(Succeed())
		vals, err := rec.Values()
		Expect(err).To(Succeed())
		Expect(vals).To(Equal([]any{"x"}))

		re := &RowsError{err: errors.New("e")}
		Expect(re.Conn()).To(BeNil())

		// Nested block comments, escaped quotes, tagged dollar quotes
		sql := `SELECT 'it''s -- @cache-max-lifetime 1s', "col""-- @cache-min-rows 9", $tag$/* @cache-max-rows 9 */$tag$ /* outer /* @cache-max-lifetime 15s */ */`
		parsed, err := ParseQueryOptions(sql)
		Expect(err).To(Succeed())
		Expect(parsed).NotTo(BeNil())
		Expect(parsed.MaxLifetime).To(Equal(15 * time.Second))
		Expect(parsed.MinRows).To(Equal(0))
		Expect(parsed.MaxRows).To(Equal(0))
	})
})

// ---------------------------------------------------------------------------
// Integration test suite (requires PGX_DATABASE_URL)
// ---------------------------------------------------------------------------

var _ = Describe("Integration", Ordered, func() {
	var (
		ctx    context.Context
		pool   *pgxpool.Pool
		cacher *MemoryQueryCacher
		q      *Querier
	)

	BeforeAll(func() {
		dsn := os.Getenv("PGX_DATABASE_URL")
		if dsn == "" {
			Skip("PGX_DATABASE_URL not set")
		}

		ctx = context.Background()

		var err error
		pool, err = pgxpool.New(ctx, dsn)
		Expect(err).To(Succeed())

		cacher, err = NewMemoryQueryCacher()
		Expect(err).To(Succeed())
		q = New(pool,
			WithCacher(cacher),
			WithMaxLifetime(time.Minute),
		)
	})

	AfterAll(func() {
		if cacher != nil {
			_ = cacher.Close()
		}
		if pool != nil {
			pool.Close()
		}
	})

	BeforeEach(func() {
		Expect(cacher.Reset(ctx)).To(Succeed())
	})

	Describe("Querier.Query", func() {
		const query = "-- @cache-max-lifetime 30s\nSELECT 1::text AS val"

		It("returns RowsRecorder on cache miss", func() {
			rows, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			Expect(rows).To(BeAssignableToTypeOf(&RowsRecorder{}))
			rows.Close()
		})

		It("returns cached Rows on second call", func() {
			rows, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			for rows.Next() {
			}
			rows.Close()
			cacher.cache.Wait()

			rows2, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			Expect(rows2).To(BeAssignableToTypeOf(&Rows{}))
			rows2.Close()
		})

		It("Reset clears cache so next call hits DB again", func() {
			rows, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			for rows.Next() {
			}
			rows.Close()
			cacher.cache.Wait()

			Expect(cacher.Reset(ctx)).To(Succeed())

			rows2, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			Expect(rows2).To(BeAssignableToTypeOf(&RowsRecorder{}))
			rows2.Close()
		})
	})

	Describe("Querier.QueryRow", func() {
		const query = "-- @cache-max-lifetime 30s\nSELECT 'cached'::text AS val"

		It("cache miss and hit cycle returns correct value", func() {
			var val string
			Expect(q.QueryRow(ctx, query).Scan(&val)).To(Succeed())
			Expect(val).To(Equal("cached"))
			cacher.cache.Wait()

			var val2 string
			Expect(q.QueryRow(ctx, query).Scan(&val2)).To(Succeed())
			Expect(val2).To(Equal("cached"))
		})
	})

	Describe("Querier.Exec", func() {
		It("executes and returns a non-empty command tag", func() {
			tag, err := q.Exec(ctx, "SELECT 1")
			Expect(err).To(Succeed())
			Expect(tag.String()).NotTo(BeEmpty())
		})
	})

	Describe("Querier.SendBatch", func() {
		It("all batch queries served from cache on second send", func() {
			batch := &pgx.Batch{}
			batch.Queue("-- @cache-max-lifetime 30s\nSELECT 1::text AS v")
			batch.Queue("-- @cache-max-lifetime 30s\nSELECT 2::text AS v")

			results := q.SendBatch(ctx, batch)
			rows1, err := results.Query()
			Expect(err).To(Succeed())
			for rows1.Next() {
			}
			rows1.Close()
			rows2, err := results.Query()
			Expect(err).To(Succeed())
			for rows2.Next() {
			}
			rows2.Close()
			Expect(results.Close()).To(Succeed())
			cacher.cache.Wait()

			results2 := q.SendBatch(ctx, batch)
			Expect(results2).To(BeAssignableToTypeOf(&BatchQuerier{}))
			Expect(results2.Close()).To(Succeed())
		})
	})

	Describe("Querier.Begin", func() {
		It("returns a *QuerierTx", func() {
			tx, err := q.Begin(ctx)
			Expect(err).To(Succeed())
			defer tx.Rollback(ctx)
			Expect(tx).To(BeAssignableToTypeOf(&QuerierTx{}))
		})

		It("transaction queries are cached via default options", func() {
			tx, err := q.Begin(ctx)
			Expect(err).To(Succeed())
			defer tx.Rollback(ctx)

			qtx := tx.(*QuerierTx)
			inner := qtx.Queryable()

			const query = "-- @cache-max-lifetime 30s\nSELECT 'tx'::text AS v"
			rows, err := inner.Query(ctx, query)
			Expect(err).To(Succeed())
			rows.Close()
		})
	})

	Describe("Query annotations", func() {
		It("@cache-min-rows skips caching when result is too small", func() {
			const query = "-- @cache-max-lifetime 30s @cache-min-rows 5\nSELECT 1 WHERE false"

			rows, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			rows.Close()
			cacher.cache.Wait()

			// Result has 0 rows < min 5, so it was not cached; second call hits DB
			rows2, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			Expect(rows2).To(BeAssignableToTypeOf(&RowsRecorder{}))
			rows2.Close()
		})

		It("@cache-max-rows skips caching when result is too large", func() {
			const query = "-- @cache-max-lifetime 30s @cache-max-rows 2\nSELECT generate_series(1,5)::text AS v"

			rows, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			for rows.Next() {
			}
			rows.Close()
			cacher.cache.Wait()

			// Result has 5 rows > max 2, so it was not cached; second call hits DB
			rows2, err := q.Query(ctx, query)
			Expect(err).To(Succeed())
			Expect(rows2).To(BeAssignableToTypeOf(&RowsRecorder{}))
			rows2.Close()
		})
	})
})
