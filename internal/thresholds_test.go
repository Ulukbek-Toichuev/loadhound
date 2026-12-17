/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func limitsForTest(rate float64, p95, p99 time.Duration, count int64) ThresholdConfig {
	return ThresholdConfig{MaxFailedRatePct: &rate, MaxSuccessP95: &p95, MaxSuccessP99: &p99, MinSuccessful: &count}
}

func TestThresholdsTOML(t *testing.T) {
	const section = "\n[workflow.scenarios.thresholds]\n"
	for _, tc := range []struct{ field, want string }{
		{"max_failed_rate_pct=-0.1", "max_failed_rate_pct"},
		{"max_failed_rate_pct=100.01", "max_failed_rate_pct"},
		{"max_failed_rate_pct=nan", "max_failed_rate_pct"},
		{"max_failed_rate_pct=+inf", "max_failed_rate_pct"},
		{"max_failed_rate_pct=-inf", "max_failed_rate_pct"},
		{`max_failed_rate_pct="1"`, "max_failed_rate_pct"},
		{`max_success_p95="0s"`, "max_success_p95"},
		{`max_success_p99="-1ns"`, "max_success_p99"},
		{`max_success_p95="bad"`, "max_success_p95"},
		{`max_success_p99="3"`, "max_success_p99"},
		{"min_successful=0", "min_successful"},
		{"min_successful=-1", "min_successful"},
		{"min_successful=1.5", "min_successful"},
		{"min_successful=2", "scenario 1 (read): thresholds.min_successful"},
		{"min_sucessful=1", "min_sucessful"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			plan, err := loadTOML(t, validTOML+section+tc.field)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, plan)
		})
	}
	for _, tc := range []struct{ mode, settings string }{
		{"iterations=5", "min_successful=10"},
		{`duration="1s"`, "min_successful=9223372036854775807"},
	} {
		config := strings.Replace(validTOML, "iterations=1", tc.mode, 1)
		config = strings.Replace(config, "threads=1", "threads=2", 1)
		plan, err := loadTOML(t, config+section+tc.settings)
		require.NoError(t, err)
		require.Contains(t, plan.Summary(), tc.settings)
	}
	plan, err := loadTOML(t, validTOML+section+"max_success_p95=250")
	require.NoError(t, err)
	require.Contains(t, plan.Summary(), "max_success_p95=250ns")

	for _, rate := range []string{"0", "0.0", "1.25", "100"} {
		plan, err := loadTOML(t, validTOML+section+"max_failed_rate_pct="+rate)
		require.NoError(t, err)
		require.NotNil(t, plan.scenarios[0].cfg.Thresholds.MaxFailedRatePct)
	}
}

func TestThresholdsWithoutLimitsOrResults(t *testing.T) {
	var result *RunResult
	require.NoError(t, result.ThresholdError())

	plan, err := loadTOML(t, validTOML+"\n[workflow.scenarios.thresholds]\n")
	require.NoError(t, err)
	require.NotContains(t, plan.Summary(), "thresholds:")
	checks := evaluateThresholds(plan.scenarios[0].cfg.Thresholds, ScenarioResult{Status: statusCompleted})
	require.Equal(t, "not_configured", checks.Status)
	require.Equal(t, []ThresholdCheck{}, checks.Checks)
}

func TestThresholdPlanIsIndependent(t *testing.T) {
	sc := &ScenarioConfig{Name: "test", Threads: 2, Iterations: 3, StatementConfig: &StatementConfig{Query: "SELECT 1"},
		Thresholds: limitsForTest(0, time.Hour, 2*time.Hour, 6)}
	cfg, d := testWorkflow(sc)
	plan := mustPlan(t, cfg)
	expected := plan.Summary()
	require.Contains(t, expected, "max_failed_rate_pct=0  max_success_p95=1h0m0s  max_success_p99=2h0m0s  min_successful=6")
	*sc.Thresholds.MinSuccessful = 7
	*sc.Thresholds.MaxFailedRatePct = math.NaN()
	*sc.Thresholds.MaxSuccessP95 = 0
	*sc.Thresholds.MaxSuccessP99 = 0
	require.Equal(t, expected, plan.Summary())
	require.Zero(t, d.opens.Load())
	logger := zerolog.Nop()
	workflow := NewWorkflow(plan, &logger)
	first, err := workflow.Run(context.Background())
	require.NoError(t, err)
	checks := first.Scenarios[0].Thresholds
	require.Equal(t, "passed", checks.Status)
	require.Len(t, checks.Checks, 4)
	*checks.Checks[0].Passed = false
	checks.Checks[1].Actual = nil
	second, err := workflow.Run(context.Background())
	require.NoError(t, err)
	require.NoError(t, second.ThresholdError())
	require.NotNil(t, second.Scenarios[0].Thresholds.Checks[1].Actual)
}

func TestThresholdsCompareRawMeasurements(t *testing.T) {
	const p95 = 250 * time.Millisecond
	const p99 = 750 * time.Millisecond
	limits := limitsForTest(1, p95, p99, 990)
	sc := ScenarioResult{Status: statusCompletedWithErrors, QueriesTotal: 1000, ErrCount: 10, FailedRate: 1, SuccessfulTotal: 990,
		Latency:        &LatencyStats{P95: time.Second, P99: time.Second},
		SuccessLatency: &LatencyStats{Count: 990, P95: p95, P99: p99}}
	pass := evaluateThresholds(limits, sc)
	require.Equal(t, "passed", pass.Status)
	require.Len(t, pass.Checks, 4)
	for _, check := range pass.Checks {
		require.True(t, *check.Passed)
	}

	sc.ErrCount, sc.FailedRate, sc.SuccessfulTotal = 11, 1.1, 989
	sc.Latency = &LatencyStats{P95: time.Millisecond, P99: time.Millisecond}
	sc.SuccessLatency = &LatencyStats{Count: 989, P95: p95 + 1, P99: p99 + 1}
	sc.Thresholds = evaluateThresholds(limits, sc)
	data, err := json.Marshal(formatReport(sc).Thresholds)
	require.NoError(t, err)
	require.JSONEq(t, `{"status":"failed","checks":[
		{"name":"max_failed_rate_pct","limit":1,"actual":1.1,"unit":"pct","passed":false},
		{"name":"max_success_p95","limit":250,"actual":250.000001,"unit":"ms","passed":false},
		{"name":"max_success_p99","limit":750,"actual":750.000001,"unit":"ms","passed":false},
		{"name":"min_successful","limit":990,"actual":989,"unit":"count","passed":false}
	]}`, string(data))
	diagnostic := (&RunResult{Scenarios: []ScenarioResult{sc}}).ThresholdError()
	require.Error(t, diagnostic)
	require.Equal(t, 4, strings.Count(diagnostic.Error(), "threshold failed"))
	require.Contains(t, diagnostic.Error(), "max_success_p95 actual=250.000001ms limit=250ms")
	require.Contains(t, diagnostic.Error(), "max_success_p99 actual=750.000001ms limit=750ms")
	require.Contains(t, diagnostic.Error(), "min_successful actual=989 limit=990")

	// Only the first check fails. Later passes must preserve the failure.
	other := evaluateThresholds(limitsForTest(1, time.Second, time.Second, 950), sc)
	require.Equal(t, "failed", other.Status)
	for i, check := range other.Checks {
		require.Equal(t, i != 0, *check.Passed)
	}
}

func TestThresholdFailureRateBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name             string
		attempts, failed int64
		limit            float64
		status           string
	}{
		{"exact decimal", 100, 7, 7, "passed"},
		{"equal", 1000, 10, 1, "passed"},
		{"above", 1000, 11, 1, "failed"},
		{"zero", 10, 0, 0, "passed"},
		{"rounded display zero", 30000, 1, 0, "failed"},
		{"unrounded", 3, 1, 33.33, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := NewMetric()
			require.NoError(t, err)
			m.QueriesTotal, m.ErrorsTotal = tc.attempts, tc.failed
			cfg := &ScenarioConfig{StatementConfig: &StatementConfig{}, Thresholds: ThresholdConfig{MaxFailedRatePct: &tc.limit}}
			sc := newScenarioResult(cfg, m)
			require.Equal(t, tc.status, sc.Thresholds.Status)
			require.Equal(t, sc.FailedRate, sc.Thresholds.Checks[0].Actual)
			if tc.attempts == 30000 {
				require.Equal(t, "0.00%", formatReport(sc).FailedRate)
				require.ErrorContains(t, (&RunResult{Scenarios: []ScenarioResult{sc}}).ThresholdError(), "errors=1/30000")
			}
		})
	}
}

func TestThresholdsUnevaluatedAndMissingData(t *testing.T) {
	limits := limitsForTest(100, time.Second, time.Second, 1)
	for _, status := range []string{statusEmpty, statusFailed, statusCanceled} {
		t.Run(status, func(t *testing.T) {
			sc := ScenarioResult{Status: status}
			if status == statusFailed {
				sc.QueriesTotal, sc.ErrCount, sc.FailedRate = 1, 1, 100
			}
			if status == statusCanceled {
				sc.QueriesTotal, sc.SuccessfulTotal = 1, 1
				sc.SuccessLatency = &LatencyStats{Count: 1}
			}
			sc.Thresholds = evaluateThresholds(limits, sc)
			require.Equal(t, "not_evaluated", sc.Thresholds.Status)
			require.Len(t, sc.Thresholds.Checks, 4)
			for _, check := range sc.Thresholds.Checks {
				require.Nil(t, check.Passed)
			}
			if status != statusCanceled {
				require.Nil(t, sc.Thresholds.Checks[1].Actual)
				require.Contains(t, sc.Thresholds.Checks[2].String(), "actual=N/A")
			}
			if status == statusEmpty {
				require.Nil(t, sc.Thresholds.Checks[0].Actual)
			}
			require.NoError(t, (&RunResult{Scenarios: []ScenarioResult{sc}}).ThresholdError())
			noLimits := evaluateThresholds(ThresholdConfig{}, sc)
			require.Equal(t, "not_configured", noLimits.Status)
			require.Empty(t, noLimits.Checks)
		})
	}
}

func TestThresholdCountsKeepIntegerPrecision(t *testing.T) {
	minimum := int64(1<<53 + 1)
	sc := ScenarioResult{Status: statusCompleted, QueriesTotal: minimum - 1, SuccessfulTotal: minimum - 1}
	checks := evaluateThresholds(ThresholdConfig{MinSuccessful: &minimum}, sc)
	require.Equal(t, "failed", checks.Status)
	data, err := json.Marshal(checks)
	require.NoError(t, err)
	require.Contains(t, string(data), `"limit":9007199254740993,"actual":9007199254740992`)
}
