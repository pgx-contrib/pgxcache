package pgxcache

import (
	"bytes"
	"context"
	"encoding"
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mitchellh/hashstructure/v2"
)

// QueryKey is a unique identifier for a query.
type QueryKey struct {
	// SQL is the SQL query.
	SQL string
	// Args are the arguments to the query.
	Args []any
}

// String returns a string representation of the query key.
func (x *QueryKey) String() string {
	if x == nil {
		return ""
	}

	fingerprint, err := hashstructure.Hash(*x, hashstructure.FormatV2, nil)
	if err != nil {
		h := fnv.New64a()
		_, _ = h.Write([]byte(x.SQL))
		for _, arg := range x.Args {
			_, _ = fmt.Fprintf(h, "\x00%T:%#v", arg, arg)
		}
		fingerprint = h.Sum64()
	}

	return fmt.Sprintf("q%da%dh%s", len(x.SQL), len(x.Args), strconv.FormatUint(fingerprint, 10))
}

// QueryItem represents a query result.
type QueryItem struct {
	// CommandTag is the command tag returned by the query.
	CommandTag string
	// Fields is the field descriptions of the query result.
	Fields []pgconn.FieldDescription
	// Rows is the query result.
	Rows [][][]byte
}

var _ encoding.BinaryMarshaler = (*QueryItem)(nil)

// queryItemAlias avoids infinite recursion because encoding/gob invokes
// encoding.BinaryMarshaler/BinaryUnmarshaler when present on the encoded type.
type queryItemAlias QueryItem

// MarshalBinary implements [encoding.BinaryMarshaler].
func (q *QueryItem) MarshalBinary() ([]byte, error) {
	buffer := &bytes.Buffer{}
	if err := gob.NewEncoder(buffer).Encode((*queryItemAlias)(q)); err != nil {
		return nil, err
	}

	return buffer.Bytes(), nil
}

var _ encoding.BinaryUnmarshaler = (*QueryItem)(nil)

// UnmarshalBinary implements [encoding.BinaryUnmarshaler].
func (q *QueryItem) UnmarshalBinary(data []byte) error {
	buffer := bytes.NewBuffer(data)
	return gob.NewDecoder(buffer).Decode((*queryItemAlias)(q))
}

// QueryCacher represents a backend cache store used by [Querier].
type QueryCacher interface {
	// Get retrieves a cached item for key. It must return (nil, nil) on a cache miss.
	Get(ctx context.Context, key *QueryKey) (*QueryItem, error)
	// Set stores item under key with the given TTL duration.
	Set(ctx context.Context, key *QueryKey, item *QueryItem, lifetime time.Duration) error
	// Delete removes a single cached entry for key.
	Delete(ctx context.Context, key *QueryKey) error
	// Reset clears all entries in the cache.
	Reset(ctx context.Context) error
	// Close releases resources held by the cache backend.
	Close() error
}

// QueryOptions represents the options that can be specified in a SQL query.
type QueryOptions struct {
	// MinRows is the minimum number of rows that the query should return.
	MinRows int
	// MaxRows is the maximum number of rows that the query should return.
	MaxRows int
	// MaxLifetime is the duration that the query result should be cached.
	MaxLifetime time.Duration
}

var patterns = []*regexp.Regexp{
	regexp.MustCompile(`(@cache-min-rows)\s+(\S+)`),
	regexp.MustCompile(`(@cache-max-rows)\s+(\S+)`),
	regexp.MustCompile(`(@cache-max-lifetime)\s+(\S+)`),
}

// extractSQLComments returns only the text inside SQL line (-- ...) and block (/* ... */)
// comments, skipping single-quoted strings, double-quoted identifiers, and dollar-quoted strings.
func extractSQLComments(sql string) string {
	var b strings.Builder
	n := len(sql)
	for i := 0; i < n; {
		switch {
		case sql[i] == '-' && i+1 < n && sql[i+1] == '-':
			start := i + 2
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			b.WriteString(sql[start:i])
			b.WriteByte('\n')
		case sql[i] == '/' && i+1 < n && sql[i+1] == '*':
			start := i + 2
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
					depth++
					i += 2
				} else if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					depth--
					if depth == 0 {
						b.WriteString(sql[start:i])
						b.WriteByte('\n')
					}
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				b.WriteString(sql[start:])
				b.WriteByte('\n')
			}
		case sql[i] == '\'':
			i++
			for i < n {
				if sql[i] == '\'' {
					i++
					if i < n && sql[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
		case sql[i] == '"':
			i++
			for i < n {
				if sql[i] == '"' {
					i++
					if i < n && sql[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
		case sql[i] == '$':
			// Check for dollar-quoted string $tag$...$tag$
			end := i + 1
			for end < n && (sql[end] == '_' || (sql[end] >= 'a' && sql[end] <= 'z') || (sql[end] >= 'A' && sql[end] <= 'Z') || (end > i+1 && sql[end] >= '0' && sql[end] <= '9')) {
				end++
			}
			if end < n && sql[end] == '$' {
				tag := sql[i : end+1]
				i = end + 1
				if idx := strings.Index(sql[i:], tag); idx >= 0 {
					i += idx + len(tag)
				} else {
					i = n
				}
			} else {
				i++
			}
		default:
			i++
		}
	}
	return b.String()
}

func parseLifetime(raw string) (time.Duration, error) {
	if strings.HasSuffix(raw, "d") {
		daysStr := strings.TrimSuffix(raw, "d")
		days, err := strconv.Atoi(daysStr)
		if err != nil || days < 0 {
			return 0, fmt.Errorf("invalid duration %q", raw)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	return value, nil
}

// ParseQueryOptions parses query options from SQL comments in a query.
// Returns (nil, nil) when no annotations are found.
// Returns (*QueryOptions, nil) when annotations are valid.
// Returns (nil, error) when an annotation value is malformed.
func ParseQueryOptions(query string) (*QueryOptions, error) {
	comments := extractSQLComments(query)
	if comments == "" {
		return nil, nil
	}

	var matches [][]string

	// prepare the matches
	for _, pattern := range patterns {
		// find the options
		item := pattern.FindAllStringSubmatch(comments, -1)
		// if the item is empty
		if len(item) != 0 {
			// append the item to the matches
			matches = append(matches, item...)
		}
	}

	if len(matches) == 0 {
		return nil, nil
	}

	options := &QueryOptions{}
	// iterate over the matches and set the options
	for _, item := range matches {
		if len(item) < 3 {
			return nil, fmt.Errorf("invalid query cache options")
		}
		// set the options fields
		switch item[1] {
		case "@cache-max-lifetime":
			value, err := parseLifetime(item[2])
			if err != nil {
				return nil, fmt.Errorf("invalid @cache-max-lifetime query option: %w", err)
			}
			options.MaxLifetime = value
		case "@cache-min-rows":
			value, err := strconv.Atoi(item[2])
			if err != nil || value < 0 {
				return nil, fmt.Errorf("invalid @cache-min-rows query option: %q", item[2])
			}
			options.MinRows = value
		case "@cache-max-rows":
			value, err := strconv.Atoi(item[2])
			if err != nil || value < 0 {
				return nil, fmt.Errorf("invalid @cache-max-rows query option: %q", item[2])
			}
			options.MaxRows = value
		}
	}

	return options, nil
}
