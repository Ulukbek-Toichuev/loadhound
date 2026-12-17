/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func useTempWorkingDir(t *testing.T) string {
	t.Helper()
	// Files are created in the process working directory. Keep this test serial.
	cwd, err := os.Getwd()
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { require.NoError(t, os.Chdir(cwd)) })
	return dir
}

func TestReportAndLogFiles(t *testing.T) {
	dir := useTempWorkingDir(t)
	sc := &ScenarioConfig{Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT 123456789"}}
	cfg, _ := testWorkflow(sc)
	cfg.OutputConfig.LogConfig = &LogConfig{ToFile: true}
	cfg.OutputConfig.ReportConfig.ToFile = true
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{ConnMaxLifeTime: time.Minute}
	plan := mustPlan(t, cfg)
	oldLevel := zerolog.GlobalLevel()
	for i := 0; i < 2; i++ {
		logger, err := plan.NewLogger()
		require.NoError(t, err)
		require.Equal(t, zerolog.InfoLevel, logger.GetLevel())
		logger.Debug().Msg("hidden debug")
		result, err := NewWorkflow(plan, &logger.Logger).Run(context.Background())
		require.NoError(t, err)
		err = GenerateReport(result, cfg.OutputConfig)
		require.NoError(t, logger.Close())
		require.NoError(t, err)
	}
	require.Equal(t, oldLevel, zerolog.GlobalLevel())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	var logs, reports int
	for _, file := range files {
		name := file.Name()
		require.NotContains(t, name, ":")
		data, err := os.ReadFile(filepath.Clean(name))
		require.NoError(t, err)
		require.NotContains(t, string(data), cfg.DbConfig.Dsn)
		require.NotContains(t, string(data), sc.StatementConfig.Query)
		switch filepath.Ext(name) {
		case ".log":
			logs++
			require.Contains(t, string(data), "Database connection established")
			require.NotContains(t, string(data), "hidden debug")
		case ".json":
			reports++
			var doc struct {
				DB       map[string]any `json:"db"`
				Workflow struct {
					Scenarios []struct {
						Report Report `json:"report"`
					} `json:"scenarios"`
				} `json:"workflow"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			require.NotContains(t, doc.DB, "dsn")
			require.Len(t, doc.Workflow.Scenarios, 1)
			report := doc.Workflow.Scenarios[0].Report
			require.Equal(t, "completed", report.Status)
			require.EqualValues(t, 1, report.ThreadsTotal)
			require.EqualValues(t, 2, report.QueriesTotal)
			require.NotEmpty(t, report.P95)
		default:
			t.Fatalf("unexpected file: %s", name)
		}
	}
	require.Equal(t, 2, logs)
	require.Equal(t, 2, reports)
}

func TestLogLevelsAreLocal(t *testing.T) {
	before := zerolog.GlobalLevel()
	cfg, _ := testWorkflow(&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT 1"}})
	cfg.OutputConfig = &OutputConfig{LogConfig: &LogConfig{Level: "debug", ToConsole: true}}
	logger, err := mustPlan(t, cfg).NewLogger()
	require.NoError(t, err)
	require.NoError(t, logger.Close())
	require.Equal(t, zerolog.DebugLevel, logger.GetLevel())
	require.Equal(t, before, zerolog.GlobalLevel())
	cfg.OutputConfig.LogConfig.Level = "bogus"
	_, err = buildExecutionPlan(cfg, ".")
	require.Error(t, err)
	cfg.OutputConfig = nil
	off, err := mustPlan(t, cfg).NewLogger()
	require.NoError(t, err)
	require.Equal(t, zerolog.Disabled, off.GetLevel())
	require.NoError(t, off.Close())
}

func TestJSONAllFailedKeepsMissingSuccessSeparateFromZero(t *testing.T) {
	m, err := NewMetric()
	require.NoError(t, err)
	start := time.Unix(10, 0)
	m.SetStartTime(start)
	require.NoError(t, m.SubmitQueryResult(&QueryResult{
		Err: errors.New("query failed"), ResponseTime: time.Nanosecond, RowsRead: 1,
	}))
	m.SetStopTime(start.Add(1250 * time.Microsecond))
	r := newScenarioResult(&ScenarioConfig{StatementConfig: &StatementConfig{}}, m)
	require.Equal(t, "failed", r.Status)
	require.Nil(t, r.SuccessLatency)
	report := formatReport(r)
	require.Equal(t, "1ns", report.P99.String())
	data, err := json.Marshal(report.Metrics)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"duration_ms": 1.25, "qps": 800, "failed_rate_pct": 100, "success_rate_pct": 0,
		"successful_total": 0, "timeouts_total": 0, "rows_read": 1, "rows_affected": 0,
		"latency_all_ms": {
			"count": 1, "min": 0.000001, "max": 0.000001,
			"p50": 0.000001, "p90": 0.000001, "p95": 0.000001, "p99": 0.000001
		},
		"latency_success_ms": {
			"count": 0, "min": null, "max": null,
			"p50": null, "p90": null, "p95": null, "p99": null
		}
	}`, string(data))
}

func TestDriverEchoDoesNotExposeInputsInReportOrLogs(t *testing.T) {
	const arg = "generated-value-marker"
	cfg, _ := testWorkflow(&ScenarioConfig{
		Threads: 1, Iterations: 2,
		StatementConfig: &StatementConfig{Query: "SELECT private_sql_marker, ?", Args: "randUUID"},
	})
	plan := mustPlan(t, cfg)
	plan.scenarios[0].statement.generators[0] = func() any { return arg }
	var logs bytes.Buffer
	logger := zerolog.New(&logs)
	result, err := NewWorkflow(plan, &logger).Run(context.Background())
	require.ErrorContains(t, err, "all 2 queries failed")
	data, err := json.Marshal(newReportDocument(result, nil))
	require.NoError(t, err)
	for _, output := range []string{logs.String(), string(data)} {
		require.Contains(t, output, "driver echoed")
		require.NotContains(t, output, cfg.DbConfig.Dsn)
		require.NotContains(t, output, "private_sql_marker")
		require.NotContains(t, output, arg)
	}
	require.Equal(t, map[string]int64{"driver echoed [redacted] SQL [redacted] value '[redacted]'": 2},
		result.Scenarios[0].TopErrorCounts)
}

func TestReportWritesThresholdsWhenConsoleFails(t *testing.T) {
	dir := useTempWorkingDir(t)
	limits := limitsForTest(1, time.Second, time.Second, 1)
	scenarios := []ScenarioResult{
		{Status: statusCompletedWithErrors, QueriesTotal: 1000, ErrCount: 11, FailedRate: 1.1, SuccessfulTotal: 989,
			SuccessLatency: &LatencyStats{Count: 989, P95: time.Millisecond, P99: time.Millisecond}},
		{Status: statusEmpty},
	}
	for i, sc := range scenarios {
		scenarios[i].Thresholds = evaluateThresholds(limits, sc)
	}
	run := &RunResult{Scenarios: scenarios}
	output := &OutputConfig{ReportConfig: &ReportConfig{ToConsole: true, ToFile: true}}

	// Simulate a closed console without closing the test runner's stdout.
	closed, err := os.Open(os.DevNull)
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	prev := os.Stdout
	t.Cleanup(func() { os.Stdout = prev })
	os.Stdout = closed
	require.ErrorIs(t, GenerateReport(run, output), os.ErrClosed)
	require.ErrorContains(t, run.ThresholdError(), "max_failed_rate_pct actual=1.1% limit=1%")

	files, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	data, err := os.ReadFile(filepath.Clean(files[0]))
	require.NoError(t, err)
	var doc reportDocument
	require.NoError(t, json.Unmarshal(data, &doc))
	require.Len(t, doc.Workflow.Scenarios, 2)
	first, second := doc.Workflow.Scenarios[0].Report.Thresholds, doc.Workflow.Scenarios[1].Report.Thresholds
	require.Len(t, first.Checks, 4)
	require.Len(t, second.Checks, 4)
	require.Equal(t, "failed", first.Status)
	require.False(t, *first.Checks[0].Passed)
	require.True(t, *first.Checks[1].Passed)
	require.Equal(t, "not_evaluated", second.Status)
	require.Nil(t, second.Checks[1].Passed)
	require.Nil(t, second.Checks[1].Actual)
}
