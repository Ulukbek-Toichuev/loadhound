/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Block the first database call until the attempt's context ends. The driver
// can report its own error instead of context.DeadlineExceeded.
func TestQueryTimeoutContinuesWithFreshContext(t *testing.T) {
	for _, tc := range []struct {
		name, query, args string
		read, affected    int64
	}{
		{"direct query", "SELECT 1", "", 1, 0},
		{"prepared query", "SELECT ?", "randBool", 1, 0},
		{"direct exec", "UPDATE widgets SET n=1", "", 0, 3},
		{"prepared exec", "UPDATE widgets SET n=?", "randBool", 0, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := &ScenarioConfig{Threads: 1, Iterations: 2, QueryTimeout: 50 * time.Millisecond,
				StatementConfig: &StatementConfig{Query: tc.query, Args: tc.args}}
			cfg, d := testWorkflow(sc)
			var calls []context.Context
			d.beforeCall = func(ctx context.Context, _ string) error {
				calls = append(calls, ctx)
				if len(calls) == 1 {
					<-ctx.Done()
					return errors.New("driver interrupted the request")
				}
				return ctx.Err()
			}
			parent, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var logs bytes.Buffer
			logger := zerolog.New(&logs)
			result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(parent)
			require.NoError(t, err)
			require.NoError(t, parent.Err())
			require.Len(t, calls, 2)
			require.ErrorIs(t, calls[0].Err(), context.DeadlineExceeded)
			require.ErrorIs(t, calls[1].Err(), context.Canceled)
			r := result.Scenarios[0]
			require.Equal(t, "completed_with_errors", r.Status)
			require.Equal(t, "iterations", r.StopReason)
			require.EqualValues(t, 2, r.IterationsTotal)
			require.EqualValues(t, 2, r.QueriesTotal)
			require.EqualValues(t, 1, r.ErrCount)
			require.EqualValues(t, 1, r.TimeoutsTotal)
			require.EqualValues(t, 1, r.SuccessfulTotal)
			require.Equal(t, 50.0, r.FailedRate)
			require.EqualValues(t, 2, r.Latency.Count)
			require.EqualValues(t, 1, r.SuccessLatency.Count)
			require.Equal(t, tc.read, r.RowsRead)
			require.Equal(t, tc.affected, r.RowsAffected)
			require.Equal(t, map[string]int64{"driver interrupted the request": 1}, r.TopErrorCounts)
			require.Equal(t, 1, strings.Count(logs.String(), `"query_timeout":true`))
			require.Equal(t, d.prepares.Load(), d.releases.Load())
			require.Equal(t, d.opens.Load(), d.closes.Load())
		})
	}
}

func TestQueryTimeoutStartsAfterArgumentsAndReleasesContext(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		timeout       time.Duration
	}{
		{"omitted", "", 0},
		{"disabled", `query_timeout="0s"`, 0},
		{"enabled", `query_timeout="1.25s"`, 1250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, d := newTestDB()
			data := strings.Replace(validTOML, "postgres", db.Driver, 1)
			data = strings.Replace(data, "threads=1", "threads=1\n"+tc.setting, 1)
			data = strings.Replace(data, `query="SELECT 1"`, `query="SELECT ?"
args="randBool"`, 1)
			plan, err := loadTOML(t, data)
			require.NoError(t, err)
			sp := plan.scenarios[0]
			require.Equal(t, tc.timeout, sp.cfg.QueryTimeout)
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			client, err := NewSQLClient(parent, &plan.db)
			require.NoError(t, err)
			defer func() { require.NoError(t, client.Close()) }()
			var generated time.Time
			sp.statement.generators[0] = func() any {
				generated = time.Now()
				return true
			}
			var call context.Context
			d.beforeCall = func(ctx context.Context, _ string) error {
				call = ctx
				return ctx.Err()
			}
			exec, err := sp.statement.bind(parent, client, 0, sp.cfg.QueryTimeout)
			require.NoError(t, err)
			defer func() { require.NoError(t, exec.Close()) }()
			require.True(t, generated.IsZero())
			q := exec.Fn(parent)
			require.NoError(t, q.Err)
			require.False(t, q.TimedOut)
			require.NoError(t, parent.Err())
			require.False(t, generated.IsZero())
			if tc.timeout == 0 {
				require.Same(t, parent, call)
				return
			}
			deadline, ok := call.Deadline()
			require.True(t, ok)
			require.False(t, deadline.Before(generated.Add(tc.timeout)))
			require.ErrorIs(t, call.Err(), context.Canceled)
		})
	}
}

func TestQueryTimeoutMergedPerScenario(t *testing.T) {
	cfg, d := testWorkflow(
		&ScenarioConfig{Name: "mixed", Threads: 2, Iterations: 2, QueryTimeout: 20 * time.Millisecond,
			StatementConfig: &StatementConfig{Query: "UPDATE slow SET n=1"}},
		&ScenarioConfig{Name: "mixed", Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT 1"}},
	)
	d.beforeCall = func(ctx context.Context, query string) error {
		if strings.HasPrefix(query, "UPDATE") {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	logger := zerolog.Nop()
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(ctx)
	require.ErrorContains(t, err, "scenario 1 (mixed): all 4 queries failed")
	require.NoError(t, ctx.Err())
	require.Len(t, result.Scenarios, 2)
	first, second := result.Scenarios[0], result.Scenarios[1]
	require.EqualValues(t, 4, first.QueriesTotal)
	require.EqualValues(t, 4, first.ErrCount)
	require.EqualValues(t, 4, first.TimeoutsTotal)
	require.EqualValues(t, 2, second.SuccessfulTotal)
	require.Zero(t, second.TimeoutsTotal)
	require.Equal(t, "completed", second.Status)
}

func BenchmarkQueryTimeout(b *testing.B) {
	for _, timeout := range []time.Duration{0, time.Second} {
		b.Run(timeout.String(), func(b *testing.B) {
			cfg, _ := newTestDB()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client, err := NewSQLClient(ctx, cfg)
			require.NoError(b, err)
			defer func() { require.NoError(b, client.Close()) }()
			plan, err := compileStatement(&StatementConfig{Query: "UPDATE widgets SET n=1"}, ".")
			require.NoError(b, err)
			statement, err := plan.bind(ctx, client, 0, timeout)
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if q := statement.Fn(ctx); q.Err != nil {
					b.Fatal(q.Err)
				}
			}
		})
	}
}

func TestQueryTimeoutDuringPoolWait(t *testing.T) {
	cfg, d := testWorkflow(&ScenarioConfig{Threads: 1, Iterations: 1, QueryTimeout: 50 * time.Millisecond,
		StatementConfig: &StatementConfig{Query: "SELECT 1"}})
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := NewSQLClient(ctx, cfg.DbConfig)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()
	logger := zerolog.Nop()
	plan := mustPlan(t, cfg)
	scenarios, err := initScenarios(ctx, &logger, plan.scenarios, client)
	require.NoError(t, err)
	defer func() { require.NoError(t, closeScenarios(scenarios)) }()

	// Reserve the only connection. No SQL should reach the driver.
	conn, err := client.DB.Conn(ctx)
	require.NoError(t, err)
	result, runErr := NewWorkflow(plan, &logger).runScenarios(ctx, client, scenarios)
	require.NoError(t, conn.Close())
	require.ErrorContains(t, runErr, "all 1 queries failed")
	require.NoError(t, ctx.Err())
	require.Zero(t, d.attempts.Load())
	require.EqualValues(t, 1, result.Pool.WaitCount)
	r := result.Scenarios[0]
	require.EqualValues(t, 1, r.QueriesTotal)
	require.EqualValues(t, 1, r.ErrCount)
	require.EqualValues(t, 1, r.TimeoutsTotal)
	require.Nil(t, r.SuccessLatency)
	next := scenarios[0].statement.Fn(ctx)
	require.NoError(t, next.Err)
	require.False(t, next.TimedOut)
	require.EqualValues(t, 1, d.attempts.Load())
}

func TestQueryTimeoutDuringRowRead(t *testing.T) {
	for _, args := range []string{"", "randBool"} {
		t.Run("args="+args, func(t *testing.T) {
			cfg, d := testWorkflow(&ScenarioConfig{Threads: 1, Iterations: 1, QueryTimeout: 50 * time.Millisecond,
				StatementConfig: &StatementConfig{Query: "SELECT timeout_read", Args: args}})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			logger := zerolog.Nop()
			result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(ctx)
			require.ErrorContains(t, err, "all 1 queries failed")
			require.NoError(t, ctx.Err())
			r := result.Scenarios[0]
			require.EqualValues(t, 1, r.RowsRead)
			require.EqualValues(t, 1, r.QueriesTotal)
			require.EqualValues(t, 1, r.ErrCount)
			require.EqualValues(t, 1, r.TimeoutsTotal)
			require.EqualValues(t, 1, r.Latency.Count)
			require.Nil(t, r.SuccessLatency)
			require.EqualValues(t, 1, d.rowsClosed.Load())
			require.Equal(t, d.prepares.Load(), d.releases.Load())
		})
	}
}

func TestQueryTimeoutParentDeadlineWins(t *testing.T) {
	cfg, d := testWorkflow(&ScenarioConfig{Threads: 1, Duration: 75 * time.Millisecond, QueryTimeout: time.Hour,
		StatementConfig: &StatementConfig{Query: "SELECT 1"}})
	d.beforeCall = func(ctx context.Context, _ string) error {
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	logger := zerolog.Nop()
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(ctx)
	require.ErrorContains(t, err, "all 1 queries failed")
	require.NoError(t, ctx.Err())
	r := result.Scenarios[0]
	require.Equal(t, "duration", r.StopReason)
	require.Equal(t, "failed", r.Status)
	require.EqualValues(t, 1, r.QueriesTotal)
	require.EqualValues(t, 1, r.ErrCount)
	require.Zero(t, r.TimeoutsTotal)
}

func TestQueryTimeoutDurationContinuesUntilParentCancellation(t *testing.T) {
	cfg, d := testWorkflow(&ScenarioConfig{
		Threads: 1, Duration: time.Minute, QueryTimeout: 50 * time.Millisecond,
		StatementConfig: &StatementConfig{Query: "SELECT 1"},
	})
	parent, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	calls := 0
	d.beforeCall = func(ctx context.Context, _ string) error {
		calls++
		if calls == 2 {
			cancel()
		}
		<-ctx.Done()
		return ctx.Err()
	}
	logger := zerolog.Nop()
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(parent)
	require.ErrorIs(t, err, context.Canceled)
	r := result.Scenarios[0]
	require.Equal(t, "canceled", r.StopReason)
	require.EqualValues(t, 2, r.QueriesTotal)
	require.EqualValues(t, 2, r.ErrCount)
	require.EqualValues(t, 1, r.TimeoutsTotal)
}

func TestQueryTimeoutEqualDeadlineBelongsToParent(t *testing.T) {
	deadline := time.Now().Add(20 * time.Millisecond)
	parent, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	attempt, stop := withQueryDeadline(parent, deadline)
	defer stop()
	<-attempt.Done()
	require.ErrorIs(t, context.Cause(attempt), context.DeadlineExceeded)
	require.ErrorIs(t, parent.Err(), context.DeadlineExceeded)
}

func TestQueryTimeoutClassification(t *testing.T) {
	for _, tc := range []struct {
		name               string
		wait, cancelParent bool
		driverErr          error
		timedOut           bool
	}{
		{"driver deadline only", false, false, context.DeadlineExceeded, false},
		{"ordinary error", false, false, errors.New("failed"), false},
		{"late success", true, false, nil, false},
		{"attempt expired before parent cancellation", true, true, context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, d := newTestDB()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := NewSQLClient(ctx, cfg)
			require.NoError(t, err)
			defer func() { require.NoError(t, client.Close()) }()
			var call context.Context
			d.beforeCall = func(attempt context.Context, _ string) error {
				call = attempt
				if tc.wait {
					<-attempt.Done()
				}
				if tc.cancelParent {
					cancel()
				}
				return tc.driverErr
			}
			timeout := time.Hour
			if tc.wait {
				timeout = 20 * time.Millisecond
			}
			stmt, err := compileStatement(&StatementConfig{Query: "UPDATE widgets SET n=1"}, ".")
			require.NoError(t, err)
			executor, err := stmt.bind(ctx, client, 0, timeout)
			require.NoError(t, err)
			q := executor.Fn(ctx)
			require.ErrorIs(t, q.Err, tc.driverErr)
			require.Equal(t, tc.timedOut, q.TimedOut)
			if tc.wait {
				require.ErrorIs(t, call.Err(), context.DeadlineExceeded)
			} else {
				require.ErrorIs(t, call.Err(), context.Canceled)
			}
		})
	}
}
