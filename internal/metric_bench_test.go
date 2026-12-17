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
)

var errBenchmark = errors.New("benchmark query failed")

func benchmarkMetric(b *testing.B) *Metric {
	b.Helper()
	m, err := NewMetric()
	if err != nil {
		b.Fatal(err)
	}
	return m
}

func benchmarkAttempt(i int) QueryResult {
	q := QueryResult{ResponseTime: time.Duration(1+i%1000) * time.Microsecond}
	if i%10 == 0 {
		q.Err = errBenchmark
	}
	return q
}

func BenchmarkMetricSubmitQueryResult(b *testing.B) {
	m := benchmarkMetric(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := benchmarkAttempt(i)
		if err := m.SubmitQueryResult(&q); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMetricMerge(b *testing.B) { benchmarkMergeWorkers(b, 1) }

func BenchmarkMetricMergeFourWorkers(b *testing.B) { benchmarkMergeWorkers(b, 4) }

func benchmarkMergeWorkers(b *testing.B, n int) {
	worker := benchmarkMetric(b)
	for i := 0; i < 1000; i++ {
		q := benchmarkAttempt(i)
		if err := worker.SubmitQueryResult(&q); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := benchmarkMetric(b)
		for range n {
			if err := target.Merge(worker); err != nil {
				b.Fatal(err)
			}
		}
	}
}
