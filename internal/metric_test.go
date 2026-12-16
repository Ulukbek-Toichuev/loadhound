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
		assert.NotNil(t, metric.Td)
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
			assert.EqualValues(t, tc.queries, metric.Td.Count())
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
		assert.NotSame(t, metric.Td, snapshot.Td)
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
