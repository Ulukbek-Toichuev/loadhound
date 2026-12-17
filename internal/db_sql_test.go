/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Exercise database/sql itself, including deferred reads and resource cleanup.
type testDriver struct {
	beforeCall                                              func(context.Context, string) error
	queryStarted                                            chan struct{}
	pingErr, closeErr                                       error
	opens, closes, prepares, releases, rowsClosed, attempts atomic.Int64
}
type testConn struct{ db *testDriver }
type testStmt struct {
	db    *testDriver
	query string
}
type testRows struct {
	ctx   context.Context
	db    *testDriver
	query string
	read  bool
}

var driverID atomic.Uint64

func newTestDB() (*DbConfig, *testDriver) {
	d := new(testDriver)
	name := fmt.Sprintf("loadhound-test-%d", driverID.Add(1))
	sql.Register(name, d)
	return &DbConfig{Driver: name, Dsn: "private-dsn-marker"}, d
}

func (d *testDriver) Open(string) (driver.Conn, error) {
	d.opens.Add(1)
	return &testConn{db: d}, nil
}
func (c *testConn) Ping(context.Context) error { return c.db.pingErr }
func (c *testConn) Begin() (driver.Tx, error)  { return nil, errors.New("unexpected transaction") }
func (c *testConn) Close() error               { c.db.closes.Add(1); return c.db.closeErr }
func (c *testConn) Prepare(q string) (driver.Stmt, error) {
	if q == "SELECT bad_prepare" {
		return nil, errors.New("prepare failed")
	}
	c.db.prepares.Add(1)
	return &testStmt{db: c.db, query: q}, nil
}
func (c *testConn) QueryContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.db.queryStarted != nil {
		close(c.db.queryStarted)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.db.query(ctx, q)
}
func (c *testConn) ExecContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	return c.db.exec(ctx, q)
}
func (s *testStmt) NumInput() int { return 1 }
func (s *testStmt) Close() error  { s.db.releases.Add(1); return nil }
func (s *testStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("expected ExecContext")
}
func (s *testStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("expected QueryContext")
}
func (s *testStmt) ExecContext(ctx context.Context, _ []driver.NamedValue) (driver.Result, error) {
	return s.db.exec(ctx, s.query)
}
func (s *testStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.query == "SELECT private_sql_marker, ?" {
		return nil, fmt.Errorf("driver echoed private-dsn-marker SQL %s value '%v'", s.query, args[0].Value)
	}
	return s.db.query(ctx, s.query)
}
func (d *testDriver) exec(ctx context.Context, q string) (driver.Result, error) {
	if d.beforeCall != nil {
		if err := d.beforeCall(ctx, q); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(3), nil
}
func (d *testDriver) query(ctx context.Context, q string) (driver.Rows, error) {
	if d.beforeCall != nil {
		if err := d.beforeCall(ctx, q); err != nil {
			return nil, err
		}
	}
	n := d.attempts.Add(1)
	if q == "SELECT fail" || (q == "SELECT partial" && n == 1) {
		return nil, errors.New("query failed")
	}
	return &testRows{ctx: ctx, db: d, query: q}, nil
}
func (r *testRows) Columns() []string { return []string{"number"} }
func (r *testRows) Close() error {
	r.db.rowsClosed.Add(1)
	if r.query == "SELECT close_error" {
		return errors.New("close failed")
	}
	return nil
}

const readDelay = 15 * time.Millisecond

func (r *testRows) Next(dest []driver.Value) error {
	if r.read {
		if r.query == "SELECT timeout_read" {
			<-r.ctx.Done()
			return r.ctx.Err()
		}
		if r.query == "SELECT late_error" {
			time.Sleep(readDelay)
			return errors.New("read failed")
		}
		return io.EOF
	}
	if r.query == "SELECT slow" {
		time.Sleep(readDelay)
	}
	dest[0] = int64(1)
	r.read = true
	return nil
}

func TestQueryTimingAndDispatch(t *testing.T) {
	cfg, d := newTestDB()
	ctx := context.Background()
	db, err := NewSQLClient(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, args := range []string{"", "randBool"} {
		for _, tc := range []struct {
			query          string
			read, affected int64
			failure        string
			delayed        bool
		}{
			{"SELECT slow", 1, 0, "", true},
			{"SELECT late_error", 1, 0, "read failed", true},
			{"SELECT close_error", 1, 0, "close failed", false},
			{"SELECT fail", 0, 0, "query failed", false},
			{"UPDATE widgets SET size=1", 0, 3, "", false},
			{"WITH x AS (SELECT 1) DELETE FROM widgets", 0, 3, "", false},
			{"INSERT INTO widgets VALUES (1) RETURNING id", 1, 0, "", false},
		} {
			t.Run(args+"/"+tc.query, func(t *testing.T) {
				stmt, err := compileStatement(&StatementConfig{Query: tc.query, Args: args}, ".")
				require.NoError(t, err)
				executor, err := stmt.bind(ctx, db, 0, 0)
				require.NoError(t, err)
				result := executor.Fn(ctx)
				require.NoError(t, executor.Close())
				require.Equal(t, tc.read, result.RowsRead)
				require.Equal(t, tc.affected, result.RowsAffected)
				if tc.failure != "" {
					require.ErrorContains(t, result.Err, tc.failure)
				} else {
					require.NoError(t, result.Err)
				}
				if tc.delayed {
					require.GreaterOrEqual(t, result.ResponseTime, readDelay)
				}
				if args != "" {
					require.Len(t, result.Args, 1)
					require.IsType(t, true, result.Args[0])
				}
			})
		}
	}
	require.EqualValues(t, 8, d.rowsClosed.Load())
	require.EqualValues(t, 7, d.prepares.Load())
	require.Equal(t, d.prepares.Load(), d.releases.Load())
}

func TestDetectQueryType(t *testing.T) {
	for query, expected := range map[string]string{
		"-- example\n SELECT 1":                                                   "query",
		"/* header /* nested */ */ SHOW tables":                                   "query",
		"# comment\nSELECT 1":                                                     "query",
		"WITH c AS (SELECT 1) UPDATE t SET n=1":                                   "exec",
		"WITH c AS (DELETE FROM t RETURNING id) SELECT * FROM c":                  "query",
		"WITH RECURSIVE x(n) AS (SELECT 1), y AS (SELECT * FROM x) DELETE FROM t": "exec",
		"INSERT INTO t VALUES (1) ReTuRnInG id":                                   "query",
		"UPDATE t SET value='where '' RETURNING x' /* returning */":               "exec",
		"UPDATE t SET value=$tag$ RETURNING $tag$":                                "exec",
		"DELETE FROM t WHERE note=\"returning\" -- RETURNING":                     "exec",
		"INSERT INTO t VALUES (1); -- returning":                                  "exec",
		"/* only comments */":                                                     "unknown",
		"":                                                                        "unknown",
	} {
		require.Equal(t, expected, DetectQueryType(query), query)
	}
}

func testWorkflow(scenarios ...*ScenarioConfig) (*RunConfig, *testDriver) {
	db, d := newTestDB()
	return &RunConfig{DbConfig: db, WorkflowConfig: &WorkflowConfig{Scenarios: scenarios}, OutputConfig: &OutputConfig{ReportConfig: &ReportConfig{}}}, d
}

func TestSQLCleanup(t *testing.T) {
	ctx := context.Background()
	cfg, d := newTestDB()
	d.pingErr = errors.New("ping failed")
	_, err := NewSQLClient(ctx, cfg)
	require.ErrorIs(t, err, d.pingErr)
	require.EqualValues(t, 1, d.closes.Load())
	d.pingErr = fmt.Errorf("cannot connect to %s", cfg.Dsn)
	_, err = NewSQLClient(ctx, cfg)
	require.ErrorContains(t, err, "[redacted]")
	require.NotContains(t, err.Error(), cfg.Dsn)

	cfg, d = newTestDB()
	client, err := NewSQLClient(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	logger := zerolog.Nop()
	scenarios := []*ScenarioConfig{
		{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT ?", Args: "randBool"}},
		{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT bad_prepare", Args: "randBool"}},
	}
	plan := mustPlan(t, &RunConfig{DbConfig: cfg, WorkflowConfig: &WorkflowConfig{Scenarios: scenarios}})
	_, err = initScenarios(ctx, &logger, plan.scenarios, client)
	require.ErrorContains(t, err, "prepare failed")
	require.EqualValues(t, 1, d.releases.Load())
	_, err = compileStatement(&StatementConfig{Query: "unknown", Args: "randBool"}, ".")
	require.ErrorContains(t, err, "unknown query type")
	require.EqualValues(t, 1, d.prepares.Load())
}

func TestWorkflowCancellationPreservesReport(t *testing.T) {
	dir := useTempWorkingDir(t)
	sc := &ScenarioConfig{Threads: 1, Iterations: 10, QueryTimeout: time.Hour, Thresholds: limitsForTest(0, time.Second, time.Second, 1), StatementConfig: &StatementConfig{Query: "SELECT 1"}}
	cfg, d := testWorkflow(sc)
	cfg.OutputConfig.ReportConfig.ToFile = true
	d.queryStarted = make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	logger := zerolog.Nop()
	done := make(chan error, 1)
	var result *RunResult
	workflow := NewWorkflow(mustPlan(t, cfg), &logger)
	go func() {
		var err error
		result, err = workflow.Run(ctx)
		done <- err
	}()
	select {
	case <-d.queryStarted:
		cancel()
	case <-ctx.Done():
		t.Fatal("query never started")
	}
	require.ErrorIs(t, <-done, context.Canceled)
	require.NotNil(t, result)
	require.Len(t, result.Scenarios, 1)
	canceled := result.Scenarios[0]
	require.Equal(t, "canceled", canceled.Status)
	require.Equal(t, "not_evaluated", canceled.Thresholds.Status)
	require.NoError(t, result.ThresholdError())
	require.Zero(t, canceled.TimeoutsTotal)
	require.EqualValues(t, 1, canceled.QueriesTotal)
	require.EqualValues(t, 1, canceled.ThreadsTotal)
	require.NoError(t, GenerateReport(result, cfg.OutputConfig))
	require.EqualValues(t, 1, d.closes.Load())
	files, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	data, err := os.ReadFile(filepath.Clean(files[0]))
	require.NoError(t, err)
	var doc reportDocument
	require.NoError(t, json.Unmarshal(data, &doc))
	require.Len(t, doc.Workflow.Scenarios, 1)
	require.Equal(t, "canceled", doc.Workflow.Scenarios[0].Report.Status)
	require.Equal(t, "not_evaluated", doc.Workflow.Scenarios[0].Report.Thresholds.Status)
	require.Nil(t, doc.Workflow.Scenarios[0].Report.Thresholds.Checks[2].Passed)
	require.Zero(t, doc.Workflow.Scenarios[0].Report.Metrics.TimeoutsTotal)
	require.Equal(t, "canceled", doc.Workflow.Scenarios[0].Report.StopReason)
	require.EqualValues(t, 1, doc.Workflow.Scenarios[0].Report.Metrics.LatencyAllMS.Count)
	require.Equal(t, latencyMS{}, doc.Workflow.Scenarios[0].Report.Metrics.LatencySuccessMS)
	require.EqualValues(t, 1, doc.Workflow.Scenarios[0].Report.QueriesTotal)
}

func TestWorkflowOutcome(t *testing.T) {
	for _, tc := range []struct {
		query, status string
		failed        int64
		wantErr       bool
	}{
		{"SELECT 1", "completed", 0, false},
		{"SELECT partial", "completed_with_errors", 1, false},
		{"SELECT fail", "failed", 3, true},
	} {
		t.Run(tc.status, func(t *testing.T) {
			sc := &ScenarioConfig{Threads: 1, Iterations: 3, StatementConfig: &StatementConfig{Query: tc.query}}
			cfg, d := testWorkflow(sc)
			var logs bytes.Buffer
			logger := zerolog.New(&logs).Level(zerolog.TraceLevel)
			result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
			if tc.wantErr {
				require.ErrorContains(t, err, "all 3 queries failed")
			} else {
				require.NoError(t, err)
			}
			require.NotNil(t, result)
			require.Len(t, result.Scenarios, 1)
			outcome := result.Scenarios[0]
			require.Equal(t, tc.status, outcome.Status)
			require.Equal(t, "iterations", outcome.StopReason)
			require.Equal(t, 3-tc.failed, outcome.SuccessfulTotal)
			require.EqualValues(t, 3, outcome.QueriesTotal)
			require.Equal(t, tc.failed, outcome.ErrCount)
			require.EqualValues(t, 3-tc.failed, bytes.Count(logs.Bytes(), []byte("Query executed successfully")))
			require.EqualValues(t, tc.failed, bytes.Count(logs.Bytes(), []byte("Query execution failed")))
			require.NotContains(t, logs.String(), "All scenarios completed successfully")
			data, err := json.Marshal(newReportDocument(result, cfg.OutputConfig))
			require.NoError(t, err)
			for _, out := range []string{string(data), logs.String()} {
				require.NotContains(t, out, cfg.DbConfig.Dsn)
				require.NotContains(t, out, tc.query)
			}
			require.Equal(t, d.opens.Load(), d.closes.Load())
		})
	}
}

func TestWorkflowReportsAllScenariosBeforeFailing(t *testing.T) {
	logger := zerolog.Nop()
	a := &ScenarioConfig{Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT fail"}}
	b := &ScenarioConfig{Threads: 2, Iterations: 3, StatementConfig: &StatementConfig{Query: "UPDATE t SET x=?", Args: "randBool"}}
	cfg, d := testWorkflow(a, b)
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 1}
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
	require.ErrorContains(t, err, "all 2 queries failed")
	require.NotNil(t, result)
	require.Len(t, result.Scenarios, 2)
	require.EqualValues(t, 2, result.Scenarios[0].ErrCount)
	require.EqualValues(t, 6, result.Scenarios[1].QueriesTotal)
	require.EqualValues(t, 2, result.Scenarios[1].ThreadsTotal)
	require.EqualValues(t, 18, result.Scenarios[1].RowsAffectedTotal)
	require.EqualValues(t, 18, result.Scenarios[1].RowsAffected)
	require.Zero(t, result.Scenarios[1].RowsRead)
	require.Equal(t, d.prepares.Load(), d.releases.Load())
	require.Equal(t, d.opens.Load(), d.closes.Load())
	cfg.OutputConfig = nil
	silent, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
	require.Error(t, err)
	require.NotNil(t, silent)
	require.Len(t, silent.Scenarios, 2)
	require.Equal(t, "failed", silent.Scenarios[0].Status)
	require.Equal(t, "completed", silent.Scenarios[1].Status)
}

func TestDriverErrorPreservesCauseAndUnrelatedText(t *testing.T) {
	cause := errors.New("1062: duplicate entry '1' for key 'x1', value 1")
	masked := driverError(cause, "", "", []any{1, ""})
	require.ErrorIs(t, masked, cause)
	require.EqualError(t, masked, "1062: duplicate entry '[redacted]' for key 'x1', value [redacted]")
	require.Same(t, cause, driverError(cause, "", "", []any{2, "missing"}))
}
