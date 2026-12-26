package pgxcache

import (
	"context"
	"strings"
)

// Event represents a query passed to [Filter] functions to decide whether the
// query is eligible for caching.
type Event struct {
	SQL  string
	Args []any
}

// Filter determines whether a query should be considered for caching.
// Returning false bypasses the cache for that query.
type Filter func(ctx context.Context, event Event) bool

// WithFilter registers a [Filter] predicate. Every registered filter must
// return true for a query to use the cache. Passing nil is ignored.
func WithFilter(fn Filter) Option {
	return func(c *config) {
		if fn != nil {
			c.filters = append(c.filters, fn)
		}
	}
}

// Accept registers a [Filter] that caches only queries matching fn.
func Accept(fn Filter) Option {
	return WithFilter(fn)
}

// Ignore registers a [Filter] that bypasses caching for queries matching fn.
func Ignore(fn Filter) Option {
	if fn == nil {
		return nil
	}
	return WithFilter(func(ctx context.Context, event Event) bool {
		return !fn(ctx, event)
	})
}

// IgnoreSQLContains bypasses caching for queries whose SQL contains any
// non-empty string in substrs. Empty strings are ignored.
func IgnoreSQLContains(substrs ...string) Option {
	patterns := make([]string, 0, len(substrs))
	for _, s := range substrs {
		if s != "" {
			patterns = append(patterns, s)
		}
	}
	if len(patterns) == 0 {
		return nil
	}
	return WithFilter(func(_ context.Context, event Event) bool {
		for _, substr := range patterns {
			if strings.Contains(event.SQL, substr) {
				return false
			}
		}
		return true
	})
}
