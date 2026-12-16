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
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

type SQLClient struct {
	DB *sql.DB
}

func NewSQLClient(ctx context.Context, dbCfg *DbConfig) (*SQLClient, error) {
	db, err := sql.Open(dbCfg.Driver, dbCfg.Dsn)
	if err != nil {
		return nil, connectionError(err, dbCfg.Dsn)
	}
	setConnPoolParams(dbCfg.ConnPoolCfg, db)
	if err := db.PingContext(ctx); err != nil {
		return nil, errors.Join(connectionError(err, dbCfg.Dsn), db.Close())
	}
	return &SQLClient{DB: db}, nil
}

// Some drivers include the input string when reporting a malformed DSN.
func connectionError(err error, dsn string) error {
	if dsn != "" && strings.Contains(err.Error(), dsn) {
		return errors.New(strings.ReplaceAll(err.Error(), dsn, "[redacted]"))
	}
	return err
}

func (sa *SQLClient) Close() error {
	return sa.DB.Close()
}

type PreparedStatement struct {
	stmt *sql.Stmt
}

func (sa *SQLClient) Prepare(ctx context.Context, query string) (*PreparedStatement, error) {
	stmt, err := sa.DB.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &PreparedStatement{stmt: stmt}, nil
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

type QueryResult struct {
	Args         []any
	Query        string
	RowsAffected int64
	ResponseTime time.Duration
	Err          error
}

func (sa *SQLClient) ExecContext(ctx context.Context, query string) *QueryResult {
	start := time.Now()
	result, err := sa.DB.ExecContext(ctx, query)
	return execResult(start, query, nil, result, err)
}

func (sa *SQLClient) QueryContext(ctx context.Context, query string) *QueryResult {
	start := time.Now()
	rows, err := sa.DB.QueryContext(ctx, query)
	return rowsResult(start, query, nil, rows, err)
}

func (sa *PreparedStatement) StmtExecContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	result, err := sa.stmt.ExecContext(ctx, args...)
	return execResult(start, query, args, result, err)
}

func (sa *PreparedStatement) StmtQueryContext(ctx context.Context, query string, args ...any) *QueryResult {
	start := time.Now()
	rows, err := sa.stmt.QueryContext(ctx, args...)
	return rowsResult(start, query, args, rows, err)
}

func execResult(start time.Time, query string, args []any, result sql.Result, err error) *QueryResult {
	var count int64
	if err == nil {
		count, err = result.RowsAffected()
	}
	return &QueryResult{Query: query, Args: args, RowsAffected: count, Err: err, ResponseTime: time.Since(start)}
}

// A driver may fetch rows lazily. Include reading, late errors and cleanup in the sample.
func rowsResult(start time.Time, query string, args []any, rows *sql.Rows, err error) *QueryResult {
	var count int64
	if err == nil {
		count, err = countRows(rows)
	}
	return &QueryResult{Query: query, Args: args, RowsAffected: count, Err: err, ResponseTime: time.Since(start)}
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
