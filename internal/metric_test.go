/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewMetric(t *testing.T) {
	t.Run("should create new metric successfully", func(t *testing.T) {
		metric, err := NewMetric()

		require.NoError(t, err)
		assert.NotNil(t, metric)
		assert.NotNil(t, metric.mu)
		assert.NotNil(t, metric.all.digest)
		assert.NotNil(t, metric.success.digest)
		assert.NotNil(t, metric.ErrMap)
		assert.Equal(t, int64(0), metric.IterationsTotal)
		assert.Equal(t, int64(0), metric.ThreadsTotal)
		assert.Equal(t, int64(0), metric.RowsAffected)
		assert.Equal(t, int64(0), metric.QueriesTotal)
		assert.Equal(t, int64(0), metric.ErrorsTotal)
		assert.True(t, metric.StartTime.IsZero())
		assert.True(t, metric.StopTime.IsZero())
		assert.Empty(t, metric.ErrMap)
	})
}

func TestMetric_SetStartTime(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	testTime := time.Now()

	t.Run("should set start time", func(t *testing.T) {
		metric.SetStartTime(testTime)

		assert.Equal(t, testTime, metric.StartTime)
	})

	t.Run("should update start time if called multiple times", func(t *testing.T) {
		newTime := testTime.Add(time.Hour)
		metric.SetStartTime(newTime)

		assert.Equal(t, newTime, metric.StartTime)
	})
}

func TestMetric_SetStopTime(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	startTime := time.Now()
	metric.SetStartTime(startTime)

	t.Run("should set stop time when after start time", func(t *testing.T) {
		stopTime := startTime.Add(time.Minute)
		metric.SetStopTime(stopTime)

		assert.Equal(t, stopTime, metric.StopTime)
	})

	t.Run("should not set stop time when before start time", func(t *testing.T) {
		originalStopTime := metric.StopTime
		beforeStartTime := startTime.Add(-time.Minute)
		metric.SetStopTime(beforeStartTime)

		assert.Equal(t, originalStopTime, metric.StopTime)
		assert.NotEqual(t, beforeStartTime, metric.StopTime)
	})

	t.Run("should set stop time when start time is zero", func(t *testing.T) {
		metricWithoutStart, err := NewMetric()
		require.NoError(t, err)

		stopTime := time.Now()
		metricWithoutStart.SetStopTime(stopTime)

		assert.Equal(t, stopTime, metricWithoutStart.StopTime)
	})

	t.Run("should set stop time equal to start time", func(t *testing.T) {
		metric.SetStopTime(startTime)

		assert.Equal(t, startTime, metric.StopTime)
	})
}

func TestMetric_AddIter(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	t.Run("should increment iterations counter", func(t *testing.T) {
		initialCount := metric.IterationsTotal

		metric.AddIter()

		assert.Equal(t, initialCount+1, metric.IterationsTotal)
	})

	t.Run("should increment multiple times", func(t *testing.T) {
		initialCount := metric.IterationsTotal
		iterations := 5

		for i := 0; i < iterations; i++ {
			metric.AddIter()
		}

		assert.Equal(t, initialCount+int64(iterations), metric.IterationsTotal)
	})
}

func TestMetric_AddThread(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	t.Run("should increment threads counter", func(t *testing.T) {
		initialCount := metric.ThreadsTotal

		metric.AddThread()

		assert.Equal(t, initialCount+1, metric.ThreadsTotal)
	})

	t.Run("should increment multiple times", func(t *testing.T) {
		initialCount := metric.ThreadsTotal
		threads := 3

		for i := 0; i < threads; i++ {
			metric.AddThread()
		}

		assert.Equal(t, initialCount+int64(threads), metric.ThreadsTotal)
	})
}

func TestMetric_SubmitQueryResult(t *testing.T) {
	timeout := errors.New("connection timeout")
	success := &QueryResult{RowsAffected: 5, ResponseTime: 100 * time.Millisecond}
	failure := &QueryResult{Err: timeout, ResponseTime: 50 * time.Millisecond}
	repeated := &QueryResult{Err: timeout, RowsAffected: 2, ResponseTime: 75 * time.Millisecond}
	other := &QueryResult{Err: errors.New("syntax error"), RowsAffected: 1, ResponseTime: 25 * time.Millisecond}
	for _, tc := range []struct {
		name                  string
		samples               []*QueryResult
		queries, failed, rows int64
		counts                map[string]int64
	}{
		{"nil result", []*QueryResult{nil}, 0, 0, 0, map[string]int64{}},
		{"success", []*QueryResult{success}, 1, 0, 5, map[string]int64{}},
		{"failure", []*QueryResult{success, failure}, 2, 1, 5, map[string]int64{"connection timeout": 1}},
		{"repeated", []*QueryResult{success, failure, repeated}, 3, 2, 7, map[string]int64{"connection timeout": 2}},
		{"mixed", []*QueryResult{success, failure, repeated, other}, 4, 3, 8, map[string]int64{"connection timeout": 2, "syntax error": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metric, err := NewMetric()
			require.NoError(t, err)
			for _, q := range tc.samples {
				require.NoError(t, metric.SubmitQueryResult(q))
			}
			assert.Equal(t, tc.queries, metric.QueriesTotal)
			assert.Equal(t, tc.failed, metric.ErrorsTotal)
			assert.Equal(t, tc.rows, metric.RowsAffected)
			assert.Equal(t, tc.counts, metric.ErrMap)
			assert.EqualValues(t, tc.queries, metric.all.digest.Count())
			assert.EqualValues(t, tc.queries-tc.failed, metric.success.digest.Count())
		})
	}
}

func TestMetric_GetSnapshot(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	// Setup some data
	startTime := time.Now()
	stopTime := startTime.Add(time.Minute)
	metric.SetStartTime(startTime)
	metric.SetStopTime(stopTime)
	metric.AddIter()
	metric.AddThread()

	queryResult := &QueryResult{
		RowsAffected: 10,
		ResponseTime: 100 * time.Millisecond,
		Err:          errors.New("test error"),
	}
	err = metric.SubmitQueryResult(queryResult)
	require.NoError(t, err)

	t.Run("should create accurate snapshot", func(t *testing.T) {
		snapshot := metric.GetSnapshot()

		assert.NotNil(t, snapshot)
		assert.Equal(t, metric.StartTime, snapshot.StartTime)
		assert.Equal(t, metric.StopTime, snapshot.StopTime)
		assert.Equal(t, metric.IterationsTotal, snapshot.IterationsTotal)
		assert.Equal(t, metric.RowsAffected, snapshot.RowsAffected)
		assert.Equal(t, metric.QueriesTotal, snapshot.QueriesTotal)
		assert.Equal(t, metric.ErrorsTotal, snapshot.ErrorsTotal)

		// Verify error map is copied
		assert.Equal(t, len(metric.ErrMap), len(snapshot.ErrMap))
		for k, v := range metric.ErrMap {
			assert.Equal(t, v, snapshot.ErrMap[k])
		}

		// Verify TDigest is cloned (not the same instance)
		assert.NotSame(t, metric.all.digest, snapshot.all.digest)
		assert.NotSame(t, metric.success.digest, snapshot.success.digest)
	})

	t.Run("snapshot should be independent", func(t *testing.T) {
		snapshot := metric.GetSnapshot()
		originalQueries := snapshot.QueriesTotal

		// Modify original metric
		metric.AddIter()
		successResult := &QueryResult{
			RowsAffected: 5,
			ResponseTime: 50 * time.Millisecond,
			Err:          nil,
		}
		err = metric.SubmitQueryResult(successResult)
		require.NoError(t, err)

		// Snapshot should remain unchanged
		assert.Equal(t, originalQueries, snapshot.QueriesTotal)
		assert.Zero(t, snapshot.success.digest.Count())
		assert.EqualValues(t, 1, metric.success.digest.Count())
		assert.NotEqual(t, metric.QueriesTotal, snapshot.QueriesTotal)
	})
}

func TestMetric_GetQPS(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	t.Run("should return 0 when no time duration", func(t *testing.T) {
		qps := metric.GetQPS()

		assert.Equal(t, float64(0), qps)
	})

	t.Run("should return 0 when stop time before start time", func(t *testing.T) {
		now := time.Now()
		metric.SetStartTime(now)
		metric.SetStopTime(now.Add(-time.Second))

		qps := metric.GetQPS()

		assert.Equal(t, float64(0), qps)
	})

	t.Run("should calculate QPS correctly", func(t *testing.T) {
		startTime := time.Now()
		metric.SetStartTime(startTime)
		metric.SetStopTime(startTime.Add(10 * time.Second))

		// Add some queries
		for i := 0; i < 50; i++ {
			queryResult := &QueryResult{
				RowsAffected: 1,
				ResponseTime: 10 * time.Millisecond,
				Err:          nil,
			}
			err = metric.SubmitQueryResult(queryResult)
			require.NoError(t, err)
		}

		qps := metric.GetQPS()

		assert.Equal(t, float64(5), qps) // 50 queries / 10 seconds = 5 QPS
	})

	t.Run("should handle fractional QPS", func(t *testing.T) {
		metric, err := NewMetric()
		require.NoError(t, err)

		startTime := time.Now()
		metric.SetStartTime(startTime)
		metric.SetStopTime(startTime.Add(3 * time.Second))

		// Add 10 queries
		for i := 0; i < 10; i++ {
			queryResult := &QueryResult{
				RowsAffected: 1,
				ResponseTime: 10 * time.Millisecond,
				Err:          nil,
			}
			err = metric.SubmitQueryResult(queryResult)
			require.NoError(t, err)
		}

		qps := metric.GetQPS()

		assert.InDelta(t, 3.333333, qps, 0.0001) // 10 queries / 3 seconds ≈ 3.33 QPS
	})
}

func TestMetric_Rates(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		success, failed         int
		successRate, failedRate float64
	}{
		{"empty", 0, 0, 0, 0}, {"success", 10, 0, 100, 0}, {"mixed", 10, 5, 200.0 / 3, 100.0 / 3}, {"failure", 0, 5, 0, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metric, err := NewMetric()
			require.NoError(t, err)
			for i := 0; i < tc.success; i++ {
				require.NoError(t, metric.SubmitQueryResult(&QueryResult{}))
			}
			for i := 0; i < tc.failed; i++ {
				require.NoError(t, metric.SubmitQueryResult(&QueryResult{Err: errors.New("query failed")}))
			}
			assert.InDelta(t, tc.successRate, metric.GetSuccessRate(), 0.0001)
			assert.InDelta(t, tc.failedRate, metric.GetFailedRate(), 0.0001)
		})
	}
}

func TestMetric_ConcurrencySafety(t *testing.T) {
	metric, err := NewMetric()
	require.NoError(t, err)

	t.Run("should handle concurrent operations safely", func(t *testing.T) {
		const numGoroutines = 10
		const operationsPerGoroutine = 100

		done := make(chan bool, numGoroutines)

		// Start multiple goroutines performing various operations
		for i := 0; i < numGoroutines; i++ {
			go func() {
				defer func() { done <- true }()

				for j := 0; j < operationsPerGoroutine; j++ {
					metric.AddIter()
					metric.AddThread()

					queryResult := &QueryResult{
						RowsAffected: 1,
						ResponseTime: time.Duration(j) * time.Millisecond,
						Err:          nil,
					}
					if j%10 == 0 {
						queryResult.Err = errors.New("test error")
					}

					_ = metric.SubmitQueryResult(queryResult)
				}
			}()
		}

		// Wait for all goroutines to complete
		for i := 0; i < numGoroutines; i++ {
			<-done
		}

		// Verify final counts
		assert.Equal(t, int64(numGoroutines*operationsPerGoroutine), metric.IterationsTotal)
		assert.Equal(t, int64(numGoroutines*operationsPerGoroutine), metric.ThreadsTotal)
		assert.Equal(t, int64(numGoroutines*operationsPerGoroutine), metric.QueriesTotal)

		// Verify error tracking
		expectedErrors := int64(numGoroutines * (operationsPerGoroutine / 10)) // Every 10th operation fails
		assert.Equal(t, expectedErrors, metric.ErrorsTotal)
		assert.Equal(t, expectedErrors, metric.ErrMap["test error"])

		// Test concurrent snapshots
		snapshot1 := metric.GetSnapshot()
		snapshot2 := metric.GetSnapshot()

		assert.Equal(t, snapshot1.QueriesTotal, snapshot2.QueriesTotal)
		assert.Equal(t, snapshot1.ErrorsTotal, snapshot2.ErrorsTotal)
	})
}

func TestMetricMergeSeparatesSuccessFromFastFailures(t *testing.T) {
	fast, err := NewMetric()
	require.NoError(t, err)
	slow, err := NewMetric()
	require.NoError(t, err)
	empty, err := NewMetric()
	require.NoError(t, err)

	// Include partial reads from failed queries. No failed latency may enter
	// the successful sample, even when all errors come from one worker.
	failure := &QueryResult{ResponseTime: time.Millisecond, RowsRead: 1, Err: errors.New("late read error")}
	for range 99 {
		require.NoError(t, fast.SubmitQueryResult(failure))
	}
	const delay = 600*time.Millisecond + time.Nanosecond
	require.NoError(t, slow.SubmitQueryResult(&QueryResult{ResponseTime: delay, RowsAffected: 2}))

	for _, workers := range [][]*Metric{{empty, fast, slow}, {slow, fast, empty}} {
		total, err := NewMetric()
		require.NoError(t, err)
		for _, worker := range workers {
			require.NoError(t, total.Merge(worker))
		}
		r := newScenarioResult(&ScenarioConfig{StatementConfig: &StatementConfig{}}, total.GetSnapshot())
		require.Equal(t, "completed_with_errors", r.Status)
		require.EqualValues(t, 100, r.QueriesTotal)
		require.EqualValues(t, 99, r.ErrCount)
		require.EqualValues(t, 1, r.SuccessfulTotal)
		require.EqualValues(t, 99, r.RowsRead)
		require.EqualValues(t, 2, r.RowsAffected)
		require.EqualValues(t, 101, r.RowsAffectedTotal)
		require.NotNil(t, r.Latency)
		require.EqualValues(t, 100, r.Latency.Count)
		require.Equal(t, time.Millisecond, r.Latency.Min)
		require.Equal(t, delay, r.Latency.Max)
		require.InDelta(t, time.Millisecond, r.Latency.P95, 1)
		require.Equal(t, &LatencyStats{
			Count: 1, Min: delay, Max: delay, P50: delay, P90: delay, P95: delay, P99: delay,
		}, r.SuccessLatency)
		report := formatReport(r)
		require.Equal(t, "99.00%", report.FailedRate)
		require.EqualValues(t, 101, report.RowsAffectedTotal)
		require.EqualValues(t, 99, report.Metrics.RowsRead)
		require.EqualValues(t, 2, report.Metrics.RowsAffected)
		require.Equal(t, 600.000001, *report.Metrics.LatencySuccessMS.P99)
		require.EqualValues(t, 99, fast.all.digest.Count())
		require.EqualValues(t, 1, slow.success.digest.Count())
	}
}

func TestMetricMergedP99UsesSamplesFromEveryWorker(t *testing.T) {
	total, err := NewMetric()
	require.NoError(t, err)
	// p95 is in the fast worker, p99 in the slow one. The largest value is
	// an outlier, so neither averaging worker percentiles nor using max works.
	for _, group := range []struct {
		count   int
		latency time.Duration
	}{{970, time.Millisecond}, {29, 90 * time.Millisecond}, {1, time.Second}} {
		worker, err := NewMetric()
		require.NoError(t, err)
		for i := 0; i < group.count; i++ {
			require.NoError(t, worker.SubmitQueryResult(&QueryResult{ResponseTime: group.latency}))
		}
		require.NoError(t, total.Merge(worker))
	}
	// Keep the two distributions distinct after the worker merges.
	require.NoError(t, total.SubmitQueryResult(&QueryResult{ResponseTime: 0, Err: errors.New("failed")}))
	r := newScenarioResult(&ScenarioConfig{StatementConfig: &StatementConfig{}}, total)
	require.EqualValues(t, 1001, r.Latency.Count)
	require.Zero(t, r.Latency.Min)
	require.EqualValues(t, 1000, r.SuccessLatency.Count)
	require.Equal(t, time.Millisecond, r.SuccessLatency.Min)
	for _, dist := range []*LatencyStats{r.Latency, r.SuccessLatency} {
		require.NotNil(t, dist)
		require.Equal(t, time.Second, dist.Max)
		require.InDelta(t, time.Millisecond, dist.P95, 1)
		require.InDelta(t, 90*time.Millisecond, dist.P99, 1)
	}
}

func TestMetricMergeDoesNotShareSamples(t *testing.T) {
	source, err := NewMetric()
	require.NoError(t, err)
	merged, err := NewMetric()
	require.NoError(t, err)
	require.NoError(t, source.SubmitQueryResult(&QueryResult{ResponseTime: time.Millisecond}))
	require.NoError(t, merged.Merge(source))
	snapshot := source.GetSnapshot()
	// Cloned digests must be safe to extend independently, including during
	// compression, where the t-digest implementation uses random numbers.
	for i, m := range []*Metric{source, merged, snapshot} {
		t.Run([]string{"source", "merged", "snapshot"}[i], func(t *testing.T) {
			t.Parallel()
			for j := range 2000 {
				require.NoError(t, m.SubmitQueryResult(&QueryResult{ResponseTime: time.Duration(j + i)}))
			}
			r := newScenarioResult(&ScenarioConfig{StatementConfig: &StatementConfig{}}, m)
			require.Equal(t, r.Latency, r.SuccessLatency)
			require.NotSame(t, r.Latency, r.SuccessLatency)
			for _, dist := range []*LatencyStats{r.Latency, r.SuccessLatency} {
				require.EqualValues(t, 2001, dist.Count)
				require.Equal(t, time.Duration(i), dist.Min)
				require.Equal(t, time.Millisecond, dist.Max)
			}
		})
	}
}
