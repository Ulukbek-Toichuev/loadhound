/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"fmt"
	"sync"
	"time"

	"github.com/caio/go-tdigest/v4"
)

const tdigestCompression = 100.0

type Metric struct {
	mu *sync.Mutex

	// TDigest for percentile calculations of response time
	Td *tdigest.TDigest

	// Timing information
	StartTime time.Time
	StopTime  time.Time
	Canceled  bool

	IterationsTotal int64
	ThreadsTotal    int64

	// Query result
	RowsAffected int64
	QueriesTotal int64
	ErrorsTotal  int64
	MinResponse  time.Duration
	MaxResponse  time.Duration

	// Error tracking
	ErrMap map[string]int64
}

func NewMetric() (*Metric, error) {
	td, err := tdigest.New(tdigest.Compression(tdigestCompression))
	if err != nil {
		return nil, fmt.Errorf("failed to create TDigest: %w", err)
	}
	return &Metric{
		mu:     &sync.Mutex{},
		Td:     td,
		ErrMap: make(map[string]int64),
	}, nil
}

func (m *Metric) SetStartTime(at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.StartTime = at
}

func (m *Metric) SetStopTime(at time.Time) {
	m.finish(at, false)
}

func (m *Metric) finish(at time.Time, canceled bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.StartTime.IsZero() && at.Before(m.StartTime) {
		return
	}
	m.StopTime = at
	m.Canceled = canceled
}

func (m *Metric) AddIter() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.IterationsTotal++
}

func (m *Metric) AddThread() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.ThreadsTotal++
}

func (m *Metric) SubmitQueryResult(q *QueryResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if q == nil {
		return nil
	}

	if err := m.Td.Add(float64(q.ResponseTime)); err != nil {
		return err
	}
	m.updateRange(q.ResponseTime, q.ResponseTime)
	m.RowsAffected += q.RowsAffected
	m.QueriesTotal++
	if q.Err != nil {
		m.ErrorsTotal++
		m.ErrMap[q.Err.Error()]++
	}
	return nil
}

func (m *Metric) updateRange(low, high time.Duration) {
	if m.QueriesTotal == 0 || low < m.MinResponse {
		m.MinResponse = low
	}
	if m.QueriesTotal == 0 || high > m.MaxResponse {
		m.MaxResponse = high
	}
}

// Merge combines a completed worker's samples without changing the scenario clock.
func (m *Metric) Merge(worker *Metric) error {
	sample := worker.GetSnapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.Td.Merge(sample.Td); err != nil {
		return err
	}
	if sample.QueriesTotal > 0 {
		m.updateRange(sample.MinResponse, sample.MaxResponse)
	}
	m.ThreadsTotal += sample.ThreadsTotal
	m.IterationsTotal += sample.IterationsTotal
	m.RowsAffected += sample.RowsAffected
	m.QueriesTotal += sample.QueriesTotal
	m.ErrorsTotal += sample.ErrorsTotal
	for msg, count := range sample.ErrMap {
		m.ErrMap[msg] += count
	}
	return nil
}

func (m *Metric) GetSnapshot() *Metric {
	m.mu.Lock()
	defer m.mu.Unlock()

	tdCopy := m.Td.Clone()

	errMapCopy := make(map[string]int64, len(m.ErrMap))
	for k, v := range m.ErrMap {
		errMapCopy[k] = v
	}

	return &Metric{
		mu:              &sync.Mutex{},
		ThreadsTotal:    m.ThreadsTotal,
		Canceled:        m.Canceled,
		MinResponse:     m.MinResponse,
		MaxResponse:     m.MaxResponse,
		StartTime:       m.StartTime,
		StopTime:        m.StopTime,
		IterationsTotal: m.IterationsTotal,
		RowsAffected:    m.RowsAffected,
		QueriesTotal:    m.QueriesTotal,
		ErrorsTotal:     m.ErrorsTotal,
		Td:              tdCopy,
		ErrMap:          errMapCopy,
	}
}

func (m *Metric) GetQPS() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	totalDuration := m.StopTime.Sub(m.StartTime).Seconds()
	if totalDuration <= 0 {
		return 0
	}
	return float64(m.QueriesTotal) / totalDuration
}

func (m *Metric) GetSuccessRate() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.QueriesTotal == 0 {
		return 0
	}
	successQueries := m.QueriesTotal - m.ErrorsTotal
	return (float64(successQueries) / float64(m.QueriesTotal)) * 100
}

func (m *Metric) GetFailedRate() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.QueriesTotal == 0 {
		return 0
	}
	return (float64(m.ErrorsTotal) / float64(m.QueriesTotal)) * 100
}
