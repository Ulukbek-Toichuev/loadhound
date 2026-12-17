/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestRunResultWithoutOutputAndConfigReuse(t *testing.T) {
	sc := &ScenarioConfig{
		Name: "read", Threads: 1, Iterations: 3,
		StatementConfig: &StatementConfig{Name: "lookup", PathToQuery: "lookup.sql", Args: "randBool"},
	}
	cfg, d := testWorkflow(sc)
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 1}
	cfg.OutputConfig = nil
	logger := zerolog.Nop()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "lookup.sql"), []byte("SELECT partial"), 0600))
	plan, err := buildExecutionPlan(cfg, dir)
	require.NoError(t, err)
	workflow := NewWorkflow(plan, &logger)

	// This driver fails just the first attempt across both runs.
	first, err := workflow.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, first.Scenarios, 1)
	one := first.Scenarios[0]
	require.Equal(t, "completed_with_errors", one.Status)
	require.EqualValues(t, 3, one.QueriesTotal)
	require.EqualValues(t, 1, one.ErrCount)
	require.NotNil(t, one.Latency)
	require.EqualValues(t, 3, one.Latency.Count)
	require.EqualValues(t, 2, one.SuccessLatency.Count)
	require.EqualValues(t, 2, one.RowsRead)
	require.Zero(t, one.RowsAffected)
	require.InDelta(t, 100.0/3, one.FailedRate, 1e-10)
	require.NoError(t, GenerateReport(first, nil))

	second, err := workflow.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, second.Scenarios, 1)
	require.Equal(t, "completed", second.Scenarios[0].Status)
	require.EqualValues(t, 3, second.Scenarios[0].QueriesTotal)
	require.Zero(t, second.Scenarios[0].ErrCount)
	require.Empty(t, second.Scenarios[0].TopErrors)
	require.EqualValues(t, 2, d.prepares.Load())
	require.Equal(t, d.prepares.Load(), d.releases.Load())
	require.Equal(t, d.opens.Load(), d.closes.Load())

	// Reusing or editing the input must not change a previously captured result.
	require.Empty(t, sc.StatementConfig.Query)
	require.Equal(t, "read", sc.Name)
	require.Nil(t, cfg.OutputConfig)
	sc.Name = "renamed"
	sc.StatementConfig.Name = "changed"
	sc.StatementConfig.PathToQuery = "other.sql"
	cfg.DbConfig.ConnPoolCfg.MaxOpenConnections = 10
	doc := newReportDocument(first, nil)
	row := doc.Workflow.Scenarios[0]
	require.Equal(t, 1, doc.DB.ConnPool.MaxOpenConnections)
	require.Equal(t, "read", row.Name)
	require.Equal(t, "lookup", row.Statement.Name)
	require.Equal(t, "lookup.sql", row.Statement.PathToQuery)
	require.Equal(t, "randBool", row.Statement.Args)
	require.Equal(t, "completed_with_errors", row.Report.Status)
	require.Equal(t, "33.33%", row.Report.FailedRate)
	require.Equal(t, map[string]int64{"query failed": 1}, row.Report.TopErrorCounts)
}

func TestConcurrentWorkflowResultsAreIndependent(t *testing.T) {
	logger := zerolog.Nop()
	cfg, d := testWorkflow(
		&ScenarioConfig{Name: "same", Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT fail"}},
		&ScenarioConfig{Name: "same", Threads: 2, Iterations: 3, StatementConfig: &StatementConfig{Query: "SELECT ?", Args: "randBool"}},
	)
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 1}
	workflow := NewWorkflow(mustPlan(t, cfg), &logger)
	var runs [4]*RunResult
	var runErrors [4]error
	var wg sync.WaitGroup
	for i := range runs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runs[i], runErrors[i] = workflow.Run(context.Background())
		}()
	}
	wg.Wait()
	for i, r := range runs {
		require.ErrorContains(t, runErrors[i], "scenario 1 (same): all 2 queries failed")
		require.NotNil(t, r)
		require.Len(t, r.Scenarios, 2)
		require.Equal(t, "failed", r.Scenarios[0].Status)
		require.EqualValues(t, 2, r.Scenarios[0].ErrCount)
		require.Equal(t, "completed", r.Scenarios[1].Status)
		require.EqualValues(t, 6, r.Scenarios[1].QueriesTotal)
	}
	runs[0].Scenarios[0].TopErrors[0] = "changed"
	runs[0].Scenarios[0].TopErrorCounts["query failed"] = 99
	runs[0].ConnPool.MaxOpenConnections = 99
	for _, r := range runs[1:] {
		require.Equal(t, []string{"query failed"}, r.Scenarios[0].TopErrors)
		require.EqualValues(t, 2, r.Scenarios[0].TopErrorCounts["query failed"])
		require.NotSame(t, runs[0].Scenarios[0].Latency, r.Scenarios[0].Latency)
		require.Equal(t, 1, r.ConnPool.MaxOpenConnections)
	}
	require.Equal(t, 1, cfg.DbConfig.ConnPoolCfg.MaxOpenConnections)
	require.Equal(t, d.prepares.Load(), d.releases.Load())
	require.Equal(t, d.opens.Load(), d.closes.Load())
}

func TestWorkflowDoesNotWriteReports(t *testing.T) {
	dir := useTempWorkingDir(t)
	cfg, _ := testWorkflow(
		&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT 1"}},
		&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT fail"}},
	)
	cfg.OutputConfig.ReportConfig.ToFile = true
	logger := zerolog.Nop()
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
	require.ErrorContains(t, err, "all 1 queries failed")
	require.NotNil(t, result)
	require.Len(t, result.Scenarios, 2)
	require.Equal(t, "completed", result.Scenarios[0].Status)
	require.Equal(t, "failed", result.Scenarios[1].Status)
	before, err := json.Marshal(newReportDocument(result, cfg.OutputConfig))
	require.NoError(t, err)
	for _, out := range []*OutputConfig{nil, {}, {ReportConfig: &ReportConfig{}}, {ReportConfig: &ReportConfig{ToConsole: true}}} {
		require.NoError(t, GenerateReport(result, out))
	}
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
	require.NoError(t, GenerateReport(result, cfg.OutputConfig))
	files, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	after, err := json.Marshal(newReportDocument(result, cfg.OutputConfig))
	require.NoError(t, err)
	require.JSONEq(t, string(before), string(after))
}

func TestWorkflowCloseErrorPreservesResult(t *testing.T) {
	cfg, d := testWorkflow(&ScenarioConfig{Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT fail"}})
	d.closeErr = errors.New("connection close failed")
	logger := zerolog.Nop()
	result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
	require.ErrorIs(t, err, d.closeErr)
	require.ErrorContains(t, err, "all 2 queries failed")
	require.NotNil(t, result)
	require.Len(t, result.Scenarios, 1)
	require.EqualValues(t, 2, result.Scenarios[0].ErrCount)
	require.EqualValues(t, 1, d.closes.Load())
}

func TestResultFormattingKeepsZeroSampleAndPrecision(t *testing.T) {
	m, err := NewMetric()
	require.NoError(t, err)
	start := time.Unix(10, 0)
	m.SetStartTime(start)
	require.NoError(t, m.SubmitQueryResult(&QueryResult{ResponseTime: 0}))
	m.SetStopTime(start.Add(3 * time.Second))
	r := newScenarioResult(&ScenarioConfig{StatementConfig: &StatementConfig{}}, m)
	require.Equal(t, 3*time.Second, r.Elapsed)
	require.InDelta(t, 1.0/3, r.QPS, 1e-12)
	require.Equal(t, &LatencyStats{Count: 1}, r.Latency)
	require.Equal(t, r.Latency, r.SuccessLatency)
	report := formatReport(r)
	require.Equal(t, "0.33", report.QPS)
	require.Equal(t, 1.0/3, report.Metrics.QPS)
	require.Equal(t, "0s", report.P99.String())
	require.Equal(t, 0.0, *report.Metrics.LatencyAllMS.P99)
	require.Equal(t, 0.0, *report.Metrics.LatencySuccessMS.P99)
	require.Equal(t, 0.0, *report.Metrics.FailedRatePct)
	data, err := json.Marshal(report)
	require.NoError(t, err)
	require.Contains(t, string(data), `"p95_resp_time":"0s"`)
}

func TestWorkflowSetupFailuresHaveNoResult(t *testing.T) {
	for _, phase := range []string{"ping", "second statement"} {
		t.Run(phase, func(t *testing.T) {
			cfg, d := testWorkflow(
				&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT ?", Args: "randBool"}},
				&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT bad_prepare", Args: "randBool"}},
			)
			logger := zerolog.Nop()
			if phase == "ping" {
				d.pingErr = errors.New("offline")
			}
			result, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(context.Background())
			if phase == "ping" {
				require.ErrorIs(t, err, d.pingErr)
				require.Zero(t, d.prepares.Load())
			} else {
				require.ErrorContains(t, err, "prepare failed")
				require.EqualValues(t, 1, d.prepares.Load())
			}
			require.Nil(t, result)
			require.Zero(t, d.attempts.Load())
			require.Equal(t, d.prepares.Load(), d.releases.Load())
			require.EqualValues(t, 1, d.closes.Load())
		})
	}
}

func TestWorkflowMeasuresOnlyPoolWaitsDuringExecution(t *testing.T) {
	cfg, _ := testWorkflow(&ScenarioConfig{
		Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT 1"},
	})
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 1}
	logger := zerolog.Nop()
	plan := mustPlan(t, cfg)
	workflow := NewWorkflow(plan, &logger)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := NewSQLClient(ctx, cfg.DbConfig)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	prepare := func() []preparedScenario {
		scenarios, err := initScenarios(ctx, &logger, plan.scenarios, client)
		require.NoError(t, err)
		return scenarios
	}
	scenarios := prepare()
	// Hold the only connection until database/sql has enqueued the query.
	conn, err := client.DB.Conn(ctx)
	require.NoError(t, err)
	done := make(chan struct{})
	var first *RunResult
	var runErr error
	go func() {
		defer close(done)
		first, runErr = workflow.runScenarios(ctx, client, scenarios)
	}()
	require.Eventually(t, func() bool { return client.DB.Stats().WaitCount == 1 }, 3*time.Second, time.Millisecond)
	require.NoError(t, conn.Close())
	<-done
	require.NoError(t, runErr)
	require.NoError(t, closeScenarios(scenarios))
	require.EqualValues(t, 1, first.Pool.WaitCount)
	// On coarse clocks a real wait can measure zero. Compare against the
	// pool's recorded duration instead of assuming a minimum timer resolution.
	require.Equal(t, client.DB.Stats().WaitDuration, first.Pool.WaitDuration)
	require.GreaterOrEqual(t, first.Scenarios[0].Latency.Min, first.Pool.WaitDuration)
	doc := newReportDocument(first, nil)
	require.EqualValues(t, 1, doc.Pool.WaitCount)
	require.Equal(t, float64(first.Pool.WaitDuration)/1e6, doc.Pool.WaitDurationMS)

	// The same pool still has a nonzero lifetime counter. This run did not wait.
	scenarios = prepare()
	second, err := workflow.runScenarios(ctx, client, scenarios)
	require.NoError(t, err)
	require.NoError(t, closeScenarios(scenarios))
	require.EqualValues(t, 1, client.DB.Stats().WaitCount)
	require.Equal(t, PoolStats{}, second.Pool)
}

func TestPoolWaitDurationPreservesFractionalMilliseconds(t *testing.T) {
	run := &RunResult{Pool: PoolStats{WaitCount: 2, WaitDuration: 1234567 * time.Nanosecond}}
	data, err := json.Marshal(newReportDocument(run, nil).Pool)
	require.NoError(t, err)
	require.JSONEq(t, `{"wait_count":2, "wait_duration_ms":1.234567}`, string(data))
}

func TestLatencyQuantilesStayWithinMeasuredRange(t *testing.T) {
	m, err := NewMetric()
	require.NoError(t, err)
	const longest = time.Duration(math.MaxInt64)
	require.NoError(t, m.SubmitQueryResult(&QueryResult{ResponseTime: longest}))
	require.Equal(t, &LatencyStats{
		Count: 1, Min: longest, Max: longest, P50: longest, P90: longest, P95: longest, P99: longest,
	}, m.all.stats())
}
