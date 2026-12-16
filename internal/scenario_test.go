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
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestScenarioAggregation(t *testing.T) {
	logger := zerolog.Nop()
	sc := &ScenarioConfig{Threads: 2, Iterations: 5, StatementConfig: &StatementConfig{Query: "SELECT 1"}}
	m, err := NewMetric()
	require.NoError(t, err)
	workers, err := InitThreads(2, NewSharedId(), nil, &logger)
	require.NoError(t, err)
	for i, w := range workers {
		n := 0
		w.statementExecutor = &StatementExecutor{Fn: func(context.Context) *QueryResult {
			n++
			msg := "A"
			if i == 1 && n > 2 {
				msg = "B"
			}
			return &QueryResult{ResponseTime: time.Duration(n) * time.Millisecond, Err: errors.New(msg)}
		}}
	}
	require.NoError(t, NewScenarioIter(&logger, sc, workers, m).Run(context.Background()))
	result := newScenarioResult(sc, m)
	require.NotNil(t, result.Latency)
	require.EqualValues(t, 2, result.ThreadsTotal)
	require.EqualValues(t, 10, result.QueriesTotal)
	require.EqualValues(t, 10, result.ErrCount)
	require.Equal(t, []string{"A", "B"}, result.TopErrors)
	require.Equal(t, map[string]int64{"A": 7, "B": 3}, result.TopErrorCounts)
	require.Equal(t, "1ms", result.Latency.Min.String())
	require.Equal(t, "5ms", result.Latency.Max.String())
	require.EqualValues(t, 10, result.Latency.Count)
	require.Nil(t, result.SuccessLatency)
	snap := m.GetSnapshot()
	require.Equal(t, m.ThreadsTotal, snap.ThreadsTotal)
	require.Equal(t, m.GetQPS(), snap.GetQPS())
	require.Equal(t, float64(100), snap.GetFailedRate())
	require.Equal(t, []string{"b", "a", "c", "d", "e"}, getTopErrors(map[string]int64{"z": 1, "a": 2, "c": 2, "b": 4, "d": 2, "e": 2}))
}

func TestDurationStopsDuringRamp(t *testing.T) {
	sc := &ScenarioConfig{Threads: 1, Duration: 20 * time.Millisecond, RampUp: time.Hour, StatementConfig: &StatementConfig{Query: "SELECT 1"}}
	cfg, d := testWorkflow(sc)
	cfg.OutputConfig.ReportConfig.ToConsole = true
	logger := zerolog.Nop()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	run, err := NewWorkflow(mustPlan(t, cfg), &logger).Run(ctx)
	require.ErrorContains(t, err, "no queries executed")
	require.NoError(t, ctx.Err())
	require.Zero(t, d.attempts.Load())
	require.NotNil(t, run)
	require.Len(t, run.Scenarios, 1)
	result := run.Scenarios[0]
	require.Equal(t, "empty", result.Status)
	require.Equal(t, "duration", result.StopReason)
	require.Nil(t, result.SuccessLatency)
	require.Nil(t, result.Latency)
	require.NoError(t, GenerateReport(run, cfg.OutputConfig))
	report := formatReport(result)
	require.Zero(t, result.ThreadsTotal)
	require.Equal(t, "N/A", report.P95.String())
	b, err := json.Marshal(report)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(b, &fields))
	for _, key := range []string{"min_resp_time", "max_resp_time", "p50_resp_time", "p90_resp_time", "p95_resp_time", "p99_resp_time"} {
		require.Contains(t, fields, key)
		require.Nil(t, fields[key])
	}
}

func TestScenarioPacingAndCancellation(t *testing.T) {
	logger := zerolog.Nop()
	for _, tc := range []struct {
		name        string
		iterations  int
		cancelFirst bool
	}{
		{"no final pause", 1, false}, {"cancel on first query", 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			sc := &ScenarioConfig{Threads: 1, Iterations: tc.iterations, Pacing: time.Hour}
			m, err := NewMetric()
			require.NoError(t, err)
			exec := &StatementExecutor{Pacing: sc.Pacing, Fn: func(context.Context) *QueryResult {
				if tc.cancelFirst {
					cancel()
				}
				return &QueryResult{}
			}}
			workers, err := InitThreads(1, NewSharedId(), exec, &logger)
			require.NoError(t, err)
			err = NewScenarioIter(&logger, sc, workers, m).Run(ctx)
			if tc.cancelFirst {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			require.EqualValues(t, 1, m.QueriesTotal)
			require.Equal(t, tc.cancelFirst, m.Canceled)
			require.False(t, workers[0].Metric.StopTime.IsZero())
		})
	}
}

func TestCancellationWaitsForRunningThreads(t *testing.T) {
	for _, kind := range []string{"duration", "iterations"} {
		t.Run(kind, func(t *testing.T) {
			logger := zerolog.Nop()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			sc := &ScenarioConfig{Threads: 2, RampUp: 100 * time.Millisecond, Iterations: 5}
			if kind == "duration" {
				sc.Duration = time.Hour
				sc.Iterations = 0
			}
			m, err := NewMetric()
			require.NoError(t, err)
			started, release := make(chan struct{}, 2), make(chan struct{})
			exec := &StatementExecutor{Fn: func(context.Context) *QueryResult {
				cancel()
				started <- struct{}{}
				<-release
				return &QueryResult{RowsAffected: 1}
			}}
			workers, err := InitThreads(2, NewSharedId(), exec, &logger)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- runScenario(ctx, sc, workers, m) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				close(release)
				t.Fatal("worker did not start")
			}
			select {
			case err := <-done:
				close(release)
				t.Fatalf("returned before the worker finished: %v", err)
			case <-time.After(15 * time.Millisecond):
				close(release)
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("worker did not stop")
			}
			require.EqualValues(t, 1, m.ThreadsTotal)
			require.EqualValues(t, 1, m.RowsAffected)
			require.EqualValues(t, 1, m.QueriesTotal)
			require.True(t, m.Canceled)
		})
	}
}

func TestDurationMergesBothWorkers(t *testing.T) {
	logger := zerolog.Nop()
	sc := &ScenarioConfig{Threads: 2, Duration: 100 * time.Millisecond}
	m, err := NewMetric()
	require.NoError(t, err)
	exec := &StatementExecutor{Pacing: time.Hour, Fn: func(ctx context.Context) *QueryResult { return &QueryResult{Err: errors.New("same")} }}
	workers, err := InitThreads(2, NewSharedId(), exec, &logger)
	require.NoError(t, err)
	require.NoError(t, NewScenarioDur(&logger, sc, workers, m).Run(context.Background()))
	require.EqualValues(t, 2, m.ThreadsTotal)
	require.EqualValues(t, 2, m.ErrMap["same"])
	require.False(t, m.Canceled)
}
