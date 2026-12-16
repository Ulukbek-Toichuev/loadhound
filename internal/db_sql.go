/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

type SQLClient struct {
	DB  *sql.DB
	dsn string
}

func NewSQLClient(ctx context.Context, dbCfg *DbConfig) (*SQLClient, error) {
	db, err := sql.Open(dbCfg.Driver, dbCfg.Dsn)
	if err != nil {
		return nil, driverError(err, dbCfg.Dsn, "", nil)
	}
	setConnPoolParams(dbCfg.ConnPoolCfg, db)
	if err := db.PingContext(ctx); err != nil {
		return nil, errors.Join(driverError(err, dbCfg.Dsn, "", nil), db.Close())
	}
	return &SQLClient{DB: db, dsn: dbCfg.Dsn}, nil
}

// Drivers may echo inputs in errors. Remove verbatim echoes before logging
// or grouping errors and keep the cause available for errors.Is/As.
type redactedDriverError struct {
	message string
	cause   error
}

func (e *redactedDriverError) Error() string { return e.message }
func (e *redactedDriverError) Unwrap() error { return e.cause }

func driverError(err error, dsn, query string, args []any) error {
	if err == nil {
		return nil
	}
	original := err.Error()
	msg := original
	for _, input := range []string{query, dsn} {
		if input != "" {
			msg = strings.ReplaceAll(msg, input, "[redacted]")
		}
	}
	for _, arg := range args {
		msg = maskArgument(msg, fmt.Sprint(arg))
	}
	if msg == original {
		return err
	}
	return &redactedDriverError{message: msg, cause: err}
}

// Match whole values so an argument like 1 does not corrupt error code 1062.
func maskArgument(msg, value string) string {
	if value == "" {
		return msg
	}
	isWord := func(b byte) bool {
		return b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b == '_'
	}
	var out strings.Builder
	start := 0
	for offset := 0; offset < len(msg); {
		i := strings.Index(msg[offset:], value)
		if i < 0 {
			break
		}
		i += offset
		offset = i + len(value)
		if (i == 0 || !isWord(msg[i-1])) && (offset == len(msg) || !isWord(msg[offset])) {
			out.WriteString(msg[start:i])
			out.WriteString("[redacted]")
			start = offset
		}
	}
	if start == 0 {
		return msg
	}
	out.WriteString(msg[start:])
	return out.String()
}

func (sa *SQLClient) Close() error {
	return sa.DB.Close()
}

type PreparedStatement struct {
	stmt   *sql.Stmt
	client *SQLClient
}

func (sa *SQLClient) Prepare(ctx context.Context, query string) (*PreparedStatement, error) {
	stmt, err := sa.DB.PrepareContext(ctx, query)
	if err != nil {
		return nil, driverError(err, sa.dsn, query, nil)
	}
	return &PreparedStatement{stmt: stmt, client: sa}, nil
}

func (ps *PreparedStatement) Close() error {
	return ps.stmt.Close()
}

func setConnPoolParams(cfg *ConnPoolCfg, db *sql.DB) {
	if cfg == nil {
		return
	}
	if cfg.MaxOpenConnections > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConnections)
	}
	if cfg.MaxIdleConnections > 0 || cfg.maxIdleSet {
		db.SetMaxIdleConns(cfg.MaxIdleConnections)
	}
	if cfg.ConnMaxLifeTime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifeTime)
	}
	if cfg.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	}
}

var errQueryTimeout = errors.New("query_timeout exceeded")

type QueryResult struct {
	Args         []any
	Query        string
	RowsRead     int64
	RowsAffected int64
	ResponseTime time.Duration
	TimedOut     bool
	Err          error
}

func (sa *SQLClient) ExecContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	result, err := sa.DB.ExecContext(ctx, query, args...)
	return sa.execResult(ctx, start, query, args, result, err)
}

func (sa *SQLClient) QueryContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	rows, err := sa.DB.QueryContext(ctx, query, args...)
	return sa.rowsResult(ctx, start, query, args, rows, err)
}

func (sa *PreparedStatement) StmtExecContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	result, err := sa.stmt.ExecContext(ctx, args...)
	return sa.client.execResult(ctx, start, query, args, result, err)
}

func (sa *PreparedStatement) StmtQueryContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	rows, err := sa.stmt.QueryContext(ctx, args...)
	return sa.client.rowsResult(ctx, start, query, args, rows, err)
}

// Capture the cause before formatting driver errors and before the attempt
// releases its context. A parent deadline or a driver's own timeout is not
// a query_timeout. A successful result stays successful even if the timer fired.
func (sa *SQLClient) queryResult(ctx context.Context, start time.Time, query string, args []any, err error) *QueryResult {
	return &QueryResult{
		Query: query, Args: args,
		ResponseTime: time.Since(start),
		TimedOut:     err != nil && context.Cause(ctx) == errQueryTimeout,
		Err:          driverError(err, sa.dsn, query, args),
	}
}

func (sa *SQLClient) execResult(ctx context.Context, start time.Time, query string, args []any, result sql.Result, err error) *QueryResult {
	var count int64
	if err == nil {
		count, err = result.RowsAffected()
	}
	q := sa.queryResult(ctx, start, query, args, err)
	q.RowsAffected = count
	return q
}

// A driver may fetch rows lazily. Include reading, late errors and cleanup in the sample.
func (sa *SQLClient) rowsResult(ctx context.Context, start time.Time, query string, args []any, rows *sql.Rows, err error) *QueryResult {
	var count int64
	if err == nil {
		count, err = countRows(rows)
	}
	q := sa.queryResult(ctx, start, query, args, err)
	q.RowsRead = count
	return q
}

func countRows(rows *sql.Rows) (int64, error) {
	if rows == nil {
		return 0, errors.New("rows is nil")
	}
	var count int64
	for rows.Next() {
		count++
	}
	err := rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	return count, err
}
