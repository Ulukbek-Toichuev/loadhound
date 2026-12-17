/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"sort"
	"time"
)

const (
	statusCompleted           = "completed"
	statusCompletedWithErrors = "completed_with_errors"
	statusFailed              = "failed"
	statusEmpty               = "empty"
	statusCanceled            = "canceled"

	stopIterations = "iterations"
	stopDuration   = "duration"
	stopCanceled   = "canceled"
)

// RunResult is a snapshot in configuration order. It holds no live workers,
// database handles, SQL text or references to the caller's configuration.
type RunResult struct {
	Driver    string
	ConnPool  *ConnPoolCfg
	Pool      PoolStats
	Scenarios []ScenarioResult
}

// PoolStats covers the shared pool during scenario execution only.
type PoolStats struct {
	WaitCount    int64
	WaitDuration time.Duration
}

// ScenarioResult keeps numeric measurements independent of report formatting.
type ScenarioResult struct {
	Name              string
	Status            string
	StopReason        string
	Thresholds        ThresholdResult
	Elapsed           time.Duration
	ThreadsTotal      int64
	IterationsTotal   int64
	QueriesTotal      int64
	SuccessfulTotal   int64
	TimeoutsTotal     int64 // Subset of ErrCount caused by query_timeout.
	QPS               float64
	SuccessRate       float64       // Percentage of all attempts.
	FailedRate        float64       // Percentage of all attempts.
	Latency           *LatencyStats // All attempts, including errors.
	SuccessLatency    *LatencyStats
	RowsRead          int64
	RowsAffected      int64
	RowsAffectedTotal int64 // Legacy sum of rows read and affected.
	ErrCount          int64
	TopErrors         []string
	TopErrorCounts    map[string]int64

	// Public settings included in the v0.2.1 report, without the query.
	settings scenarioSettings
}

type scenarioSettings struct {
	iterations, threads                    int
	duration, pacing, rampUp, queryTimeout time.Duration
	statementName, pathToQuery, args       string
}

// A nil *LatencyStats denotes no samples. A measured zero is a valid duration.
type LatencyStats struct {
	Count                        uint64
	Min, Max, P50, P90, P95, P99 time.Duration
}

func (d latencyDistribution) stats() *LatencyStats {
	if d.digest.Count() == 0 {
		return nil
	}
	// Interpolation at the tails can extend past the observed range. Bound
	// the estimate before converting to nanoseconds, even at MaxInt64.
	quantile := func(p float64) time.Duration {
		value := d.digest.Quantile(p)
		if value >= float64(d.max) {
			return d.max
		}
		return max(d.min, time.Duration(value))
	}
	return &LatencyStats{
		Count: d.digest.Count(),
		Min:   d.min,
		Max:   d.max,
		P50:   quantile(.50),
		P90:   quantile(.90),
		P95:   quantile(.95),
		P99:   quantile(.99),
	}
}

func newRunResult(db *DbConfig, scenarios []preparedScenario) *RunResult {
	result := &RunResult{Driver: db.Driver, Scenarios: make([]ScenarioResult, len(scenarios))}
	if db.ConnPoolCfg != nil {
		pool := *db.ConnPoolCfg
		pool.LegacyLifetime = nil // Resolved by the TOML loader.
		result.ConnPool = &pool
	}
	for i, sc := range scenarios {
		result.Scenarios[i] = newScenarioResult(sc.cfg, sc.metric)
	}
	return result
}

// Metrics are read only after all workers and scenario merges have finished.
func newScenarioResult(cfg *ScenarioConfig, m *Metric) ScenarioResult {
	stmt := cfg.StatementConfig
	r := ScenarioResult{
		Name:       cfg.Name,
		StopReason: stopIterations,
		settings: scenarioSettings{
			iterations:    cfg.Iterations,
			threads:       cfg.Threads,
			duration:      cfg.Duration,
			pacing:        cfg.Pacing,
			rampUp:        cfg.RampUp,
			queryTimeout:  cfg.QueryTimeout,
			statementName: stmt.Name,
			pathToQuery:   stmt.PathToQuery,
			args:          stmt.Args,
		},
		Elapsed:           m.StopTime.Sub(m.StartTime),
		ThreadsTotal:      m.ThreadsTotal,
		IterationsTotal:   m.IterationsTotal,
		QueriesTotal:      m.QueriesTotal,
		SuccessfulTotal:   m.QueriesTotal - m.ErrorsTotal,
		Latency:           m.all.stats(),
		QPS:               m.GetQPS(),
		SuccessRate:       m.GetSuccessRate(),
		FailedRate:        m.GetFailedRate(),
		RowsRead:          m.RowsRead,
		RowsAffected:      m.RowsAffected,
		RowsAffectedTotal: m.RowsRead + m.RowsAffected,
		ErrCount:          m.ErrorsTotal,
		TimeoutsTotal:     m.TimeoutsTotal,
		TopErrors:         getTopErrors(m.ErrMap),
		TopErrorCounts:    make(map[string]int64),
	}
	if m.ErrorsTotal == 0 && r.Latency != nil {
		// Identical samples should have identical estimates, even when the
		// two digests happened to compress their centroids differently.
		success := *r.Latency
		r.SuccessLatency = &success
	} else {
		r.SuccessLatency = m.success.stats()
	}
	if cfg.Duration > 0 {
		r.StopReason = stopDuration
	}
	switch {
	case m.Canceled:
		r.StopReason = stopCanceled
		r.Status = statusCanceled
	case m.QueriesTotal == 0:
		r.Status = statusEmpty
	case m.ErrorsTotal == m.QueriesTotal:
		r.Status = statusFailed
	case m.ErrorsTotal > 0:
		r.Status = statusCompletedWithErrors
	default:
		r.Status = statusCompleted
	}
	r.Thresholds = evaluateThresholds(cfg.Thresholds, r)
	for _, msg := range r.TopErrors {
		r.TopErrorCounts[msg] = m.ErrMap[msg]
	}
	return r
}

type errKV struct {
	key   string
	value int64
}

// Get top 5 errors by count
func getTopErrors(errMap map[string]int64) []string {
	const maxErrLen = 5

	// Mapping to slice for sorting
	errKVs := make([]errKV, 0, len(errMap))
	for k, v := range errMap {
		errKVs = append(errKVs, errKV{k, v})
	}

	// Sorting by desc
	sort.Slice(errKVs, func(i, j int) bool {
		if errKVs[i].value == errKVs[j].value {
			return errKVs[i].key < errKVs[j].key
		}
		return errKVs[i].value > errKVs[j].value
	})

	n := len(errKVs)
	if n > maxErrLen {
		n = maxErrLen
	}

	errSlice := make([]string, 0, n)
	for i := 0; i < n; i++ {
		errSlice = append(errSlice, errKVs[i].key)
	}

	return errSlice
}
