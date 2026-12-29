package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// How much the queries of one request may load. The rows and the answer made
// of them are in memory together, so internal/web sets this memory aside
// before the request runs (web.answerGate) and the store keeps to it.

// ErrTooMuchData ends a query that would load more than its context allows.
var ErrTooMuchData = errors.New("the answer would hold too much data")

// rowCost is counted for a row besides its data: its memory in the rows and
// again in the answer. Without it many tiny rows would count as little.
const rowCost = 256

// columnCost is counted for a column besides its data.
const columnCost = 16

type readMeterKey struct{}

// readMeter counts what the queries of a request load. A request runs its
// queries one after the other.
type readMeter struct {
	limit, used int
	last        bool
}

func meterOf(ctx context.Context) *readMeter {
	m, _ := ctx.Value(readMeterKey{}).(*readMeter)
	return m
}

// WithReadLimit limits what the queries run with the context load together:
// limit bytes of rows, text as long as JSON writes it. Over it, a query ends
// with ErrTooMuchData. last says that the caller will not try again with a
// larger limit: only then folder names are left out to fit. Queries for one
// row and those of a connection of their own are not counted.
func WithReadLimit(ctx context.Context, limit int, last bool) context.Context {
	return context.WithValue(ctx, readMeterKey{}, &readMeter{limit: limit, last: last})
}

// dropped is the context for rows that are dropped before the next ones are
// read: they count afresh, against the same limit.
func dropped(ctx context.Context) context.Context {
	if m := meterOf(ctx); m != nil {
		return WithReadLimit(ctx, m.limit, m.last)
	}
	return ctx
}

// attempt runs read. If read loads too much, its rows are dropped, so their
// count is taken back. What was loaded before it stays counted, because the
// answer holds both.
func attempt(ctx context.Context, read func() error) error {
	m := meterOf(ctx)
	if m == nil {
		return read()
	}
	before := m.used
	err := read()
	if errors.Is(err, ErrTooMuchData) {
		m.used = before
	}
	return err
}

// mustShorten reports that err is a read over the last limit: what can be
// left out of the answer is left out now.
func mustShorten(ctx context.Context, err error) bool {
	m := meterOf(ctx)
	return m != nil && m.last && errors.Is(err, ErrTooMuchData)
}

// InPages runs read with size, and again with a quarter of it as long as it
// loads too much, down to 1. For lists that a cursor continues.
func InPages(ctx context.Context, size int, read func(size int) error) error {
	for {
		err := attempt(ctx, func() error { return read(size) })
		if size <= 1 || !errors.Is(err, ErrTooMuchData) {
			return err
		}
		size = max(1, size/4)
	}
}

// maxFolderLists is the most that the folder names of one answer load once
// some are left out: half of the largest limit, so that the rest of the
// answer has room beside them. A variable for tests.
var maxFolderLists int64 = 32 << 20

// The cost of a folder in an answer besides its name, for the queries that
// add up the folder lists: a row of ListFolderCounts, whose columns repeat
// the account, or an element of an array.
const (
	folderRowCost     = 700
	folderElementCost = 32
)

// tooLarge returns the keys whose lists do not fit maxFolderLists together.
// lists is sorted by size, the smallest first, so the largest are left out
// and a small list stays whatever the others hold.
func tooLarge[K comparable, L any](lists []L, of func(L) (key K, size int64)) []K {
	out := []K{}
	var sum int64
	for _, l := range lists {
		key, size := of(l)
		if sum += size; sum > maxFolderLists {
			out = append(out, key)
		}
	}
	return out
}

// limitedPool is the pool whose queries keep to WithReadLimit.
type limitedPool struct{ *pgxpool.Pool }

func (p limitedPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := p.Pool.Query(ctx, sql, args...)
	return limitRows(ctx, rows), err
}

func (p limitedPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.BeginTx(ctx, pgx.TxOptions{})
}

func (p limitedPool) BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, o)
	if err != nil {
		return nil, err
	}
	return limitedTx{tx}, nil
}

type limitedTx struct{ pgx.Tx }

func (t limitedTx) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := t.Tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return limitedTx{tx}, nil
}

func (t limitedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := t.Tx.Query(ctx, sql, args...)
	return limitRows(ctx, rows), err
}

func limitRows(ctx context.Context, rows pgx.Rows) pgx.Rows {
	m := meterOf(ctx)
	if m == nil || rows == nil {
		return rows
	}
	return &limitedRows{Rows: rows, m: m}
}

type limitedRows struct {
	pgx.Rows
	m   *readMeter
	err error
}

func (r *limitedRows) Next() bool {
	if r.err != nil || !r.Rows.Next() {
		return false
	}
	r.m.used += rowCost
	fields := r.FieldDescriptions()
	for i, v := range r.RawValues() {
		r.m.used += columnCost + dataLen(v, fields[i].DataTypeOID)
	}
	if r.m.used > r.m.limit {
		r.err = ErrTooMuchData
		r.Close()
		return false
	}
	return true
}

func (r *limitedRows) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.Rows.Err()
}

// dataLen is the length of a value as JSON writes it: <, >, &, most control
// characters and the two line separators of JavaScript become \u00XX. A zero
// byte is none of them: PostgreSQL's text has none, only numbers and the
// lengths in an array do.
func dataLen(v []byte, oid uint32) int {
	n := len(v)
	if oid == pgtype.ByteaOID {
		return n
	}
	for i, b := range v {
		switch {
		case b == '"' || b == '\\' || b == '\b' || b == '\f' || b == '\n' || b == '\r' || b == '\t':
			n++
		case b == '<' || b == '>' || b == '&' || b > 0 && b < 0x20:
			n += 5
		case b == 0xE2 && i+2 < len(v) && v[i+1] == 0x80 && v[i+2]&^1 == 0xA8:
			n += 3
		}
	}
	return n
}
