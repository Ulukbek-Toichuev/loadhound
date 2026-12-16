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
)

// RunResult is a snapshot in configuration order. It holds no live workers,
// database handles, SQL text or references to the caller's configuration.
type RunResult struct {
	Driver    string
	ConnPool  *ConnPoolCfg
	Scenarios []ScenarioResult
}

// ScenarioResult keeps numeric measurements independent of report formatting.
type ScenarioResult struct {
	Name              string
	Status            string
	Elapsed           time.Duration
	ThreadsTotal      int64
	IterationsTotal   int64
	QueriesTotal      int64
	QPS               float64
	SuccessRate       float64 // Percentage of all attempts.
	FailedRate        float64 // Percentage of all attempts.
	Latency           *LatencyStats
	RowsAffectedTotal int64
	ErrCount          int64
	TopErrors         []string
	TopErrorCounts    map[string]int64

	// Public settings included in the v0.2.1 report, without the query.
	settings scenarioSettings
}

type scenarioSettings struct {
	iterations, threads              int
	duration, pacing, rampUp         time.Duration
	statementName, pathToQuery, args string
}

// LatencyStats describes all attempts. A nil Latency denotes no samples.
type LatencyStats struct {
	Min, Max, P50, P90, P95 time.Duration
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
		Name: cfg.Name,
		settings: scenarioSettings{
			iterations:    cfg.Iterations,
			threads:       cfg.Threads,
			duration:      cfg.Duration,
			pacing:        cfg.Pacing,
			rampUp:        cfg.RampUp,
			statementName: stmt.Name,
			pathToQuery:   stmt.PathToQuery,
			args:          stmt.Args,
		},
		Elapsed:           m.StopTime.Sub(m.StartTime),
		ThreadsTotal:      m.ThreadsTotal,
		IterationsTotal:   m.IterationsTotal,
		QueriesTotal:      m.QueriesTotal,
		QPS:               m.GetQPS(),
		SuccessRate:       m.GetSuccessRate(),
		FailedRate:        m.GetFailedRate(),
		RowsAffectedTotal: m.RowsAffected,
		ErrCount:          m.ErrorsTotal,
		TopErrors:         getTopErrors(m.ErrMap),
		TopErrorCounts:    make(map[string]int64),
	}
	switch {
	case m.Canceled:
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
	for _, msg := range r.TopErrors {
		r.TopErrorCounts[msg] = m.ErrMap[msg]
	}
	if m.Td.Count() > 0 {
		r.Latency = &LatencyStats{
			Min: m.MinResponse,
			Max: m.MaxResponse,
			P50: time.Duration(m.Td.Quantile(.50)),
			P90: time.Duration(m.Td.Quantile(.90)),
			P95: time.Duration(m.Td.Quantile(.95)),
		}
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
