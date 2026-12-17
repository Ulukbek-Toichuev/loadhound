/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/caio/go-tdigest/v4"
)

const tdigestCompression = 100.0

type Metric struct {
	mu *sync.Mutex

	all, success latencyDistribution

	// Timing information
	StartTime time.Time
	StopTime  time.Time
	Canceled  bool

	IterationsTotal int64
	ThreadsTotal    int64

	// Query result
	RowsRead      int64
	RowsAffected  int64
	QueriesTotal  int64
	ErrorsTotal   int64
	TimeoutsTotal int64

	// Error tracking
	ErrMap map[string]int64
}

// Keep exact extrema alongside the approximate quantiles, including zero.
type latencyDistribution struct {
	digest   *tdigest.TDigest
	min, max time.Duration
}

// TDigest.Clone copies the RNG by reference. Use Go's concurrency-safe
// generator so a snapshot and its source never share mutable RNG state.
type digestRNG struct{}

func (digestRNG) Float32() float32 { return rand.Float32() } // #nosec G404 -- centroid selection
func (digestRNG) Intn(n int) int   { return rand.IntN(n) }   // #nosec G404 -- centroid selection

func NewMetric() (*Metric, error) {
	m := &Metric{mu: &sync.Mutex{}, ErrMap: make(map[string]int64)}
	for _, d := range []*latencyDistribution{&m.all, &m.success} {
		td, err := tdigest.New(tdigest.Compression(tdigestCompression), tdigest.RandomNumberGenerator(digestRNG{}))
		if err != nil {
			return nil, fmt.Errorf("failed to create TDigest: %w", err)
		}
		d.digest = td
	}
	return m, nil
}

func (d *latencyDistribution) include(low, high time.Duration) {
	if d.digest.Count() == 0 || low < d.min {
		d.min = low
	}
	if d.digest.Count() == 0 || high > d.max {
		d.max = high
	}
}

func (d *latencyDistribution) add(elapsed time.Duration) error {
	d.include(elapsed, elapsed)
	return d.digest.Add(float64(elapsed))
}

func (d *latencyDistribution) mergeSnapshot(other latencyDistribution) error {
	if other.digest.Count() == 0 {
		return nil
	}
	// The first nonempty snapshot is already a private copy. Adopting it
	// avoids re-inserting its centroids and approximating the data twice.
	if d.digest.Count() == 0 {
		*d = other
		return nil
	}
	d.include(other.min, other.max)
	// Merge shuffles the private snapshot in place, never the worker's samples.
	return d.digest.MergeDestructive(other.digest)
}

func (d latencyDistribution) clone() latencyDistribution {
	d.digest = d.digest.Clone()
	return d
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

	if err := m.all.add(q.ResponseTime); err != nil {
		return err
	}
	if q.Err == nil {
		if err := m.success.add(q.ResponseTime); err != nil {
			return err
		}
	}
	m.RowsRead += q.RowsRead
	m.RowsAffected += q.RowsAffected
	m.QueriesTotal++
	if q.Err != nil {
		m.ErrorsTotal++
		if q.TimedOut {
			m.TimeoutsTotal++
		}
		m.ErrMap[q.Err.Error()]++
	}
	return nil
}

// Merge combines a completed worker's samples without changing the scenario clock.
func (m *Metric) Merge(worker *Metric) error {
	sample := worker.GetSnapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.all.mergeSnapshot(sample.all); err != nil {
		return err
	}
	if err := m.success.mergeSnapshot(sample.success); err != nil {
		return err
	}
	m.ThreadsTotal += sample.ThreadsTotal
	m.IterationsTotal += sample.IterationsTotal
	m.RowsRead += sample.RowsRead
	m.RowsAffected += sample.RowsAffected
	m.QueriesTotal += sample.QueriesTotal
	m.ErrorsTotal += sample.ErrorsTotal
	m.TimeoutsTotal += sample.TimeoutsTotal
	for msg, count := range sample.ErrMap {
		m.ErrMap[msg] += count
	}
	return nil
}

func (m *Metric) GetSnapshot() *Metric {
	m.mu.Lock()
	defer m.mu.Unlock()

	errMapCopy := make(map[string]int64, len(m.ErrMap))
	for k, v := range m.ErrMap {
		errMapCopy[k] = v
	}

	return &Metric{
		mu:              &sync.Mutex{},
		ThreadsTotal:    m.ThreadsTotal,
		Canceled:        m.Canceled,
		all:             m.all.clone(),
		success:         m.success.clone(),
		StartTime:       m.StartTime,
		StopTime:        m.StopTime,
		IterationsTotal: m.IterationsTotal,
		RowsRead:        m.RowsRead,
		RowsAffected:    m.RowsAffected,
		QueriesTotal:    m.QueriesTotal,
		ErrorsTotal:     m.ErrorsTotal,
		TimeoutsTotal:   m.TimeoutsTotal,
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
	// Multiplying first avoids turning an exact 7/100 into 7.000000000000001%.
	return 100 * float64(m.ErrorsTotal) / float64(m.QueriesTotal)
}
