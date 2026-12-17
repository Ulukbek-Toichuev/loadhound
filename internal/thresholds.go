/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Pointers distinguish an omitted limit from an explicit zero.
type ThresholdConfig struct {
	MaxFailedRatePct *float64       `toml:"max_failed_rate_pct"`
	MaxSuccessP95    *time.Duration `toml:"max_success_p95"`
	MaxSuccessP99    *time.Duration `toml:"max_success_p99"`
	MinSuccessful    *int64         `toml:"min_successful"`
}

func copyLimit[T any](limit *T) *T {
	if limit == nil {
		return nil
	}
	v := *limit
	return &v
}

func (t ThresholdConfig) clone() ThresholdConfig {
	return ThresholdConfig{
		MaxFailedRatePct: copyLimit(t.MaxFailedRatePct),
		MaxSuccessP95:    copyLimit(t.MaxSuccessP95),
		MaxSuccessP99:    copyLimit(t.MaxSuccessP99),
		MinSuccessful:    copyLimit(t.MinSuccessful),
	}
}

// attempts is zero for duration-based scenarios, whose query count is unknown.
func (t ThresholdConfig) validate(attempts int64) error {
	if v := t.MaxFailedRatePct; v != nil && (math.IsNaN(*v) || *v < 0 || *v > 100) {
		return errors.New("max_failed_rate_pct must be a finite percentage between 0 and 100 inclusive")
	}
	if v := t.MaxSuccessP95; v != nil && *v <= 0 {
		return errors.New("max_success_p95 must be a positive duration")
	}
	if v := t.MaxSuccessP99; v != nil && *v <= 0 {
		return errors.New("max_success_p99 must be a positive duration")
	}
	if v := t.MinSuccessful; v != nil {
		if *v <= 0 {
			return errors.New("min_successful must be a positive integer")
		}
		if attempts > 0 && *v > attempts {
			return fmt.Errorf("min_successful (%d) exceeds the planned attempt count (%d)", *v, attempts)
		}
	}
	return nil
}

func (t ThresholdConfig) summary() string {
	var fields []string
	if v := t.MaxFailedRatePct; v != nil {
		fields = append(fields, fmt.Sprintf("max_failed_rate_pct=%g", *v))
	}
	if v := t.MaxSuccessP95; v != nil {
		fields = append(fields, "max_success_p95="+v.String())
	}
	if v := t.MaxSuccessP99; v != nil {
		fields = append(fields, "max_success_p99="+v.String())
	}
	if v := t.MinSuccessful; v != nil {
		fields = append(fields, fmt.Sprintf("min_successful=%d", *v))
	}
	return strings.Join(fields, "  ")
}

const (
	thresholdNotConfigured = "not_configured"
	thresholdNotEvaluated  = "not_evaluated"
	thresholdPassed        = "passed"
	thresholdFailed        = "failed"
)

type ThresholdResult struct {
	Status string           `json:"status"`
	Checks []ThresholdCheck `json:"checks"`
}

// Counts remain int64. Percentages and milliseconds are float64. A missing
// measurement or a check that was not evaluated is represented by null.
type ThresholdCheck struct {
	Name   string `json:"name"`
	Limit  any    `json:"limit"`
	Actual any    `json:"actual"`
	Unit   string `json:"unit"`
	Passed *bool  `json:"passed"`
}

func evaluateThresholds(t ThresholdConfig, sc ScenarioResult) ThresholdResult {
	result := ThresholdResult{Status: thresholdNotConfigured, Checks: []ThresholdCheck{}}
	evaluate := sc.Status == statusCompleted || sc.Status == statusCompletedWithErrors
	add := func(name, unit string, limit, actual any, passed bool) {
		check := ThresholdCheck{Name: name, Unit: unit, Limit: limit, Actual: actual}
		if !evaluate {
			result.Status = thresholdNotEvaluated
		} else {
			check.Passed = &passed
			if !passed {
				result.Status = thresholdFailed
			} else if result.Status != thresholdFailed {
				result.Status = thresholdPassed
			}
		}
		result.Checks = append(result.Checks, check)
	}

	if limit := t.MaxFailedRatePct; limit != nil {
		var rate any
		if sc.QueriesTotal > 0 {
			rate = sc.FailedRate
		}
		add("max_failed_rate_pct", "pct", *limit, rate, rate != nil && sc.FailedRate <= *limit)
	}
	// Compare durations in nanoseconds, before converting to report units.
	latency := func(name string, limit *time.Duration, actual time.Duration) {
		if limit == nil {
			return
		}
		if sc.SuccessLatency == nil {
			add(name, "ms", milliseconds(*limit), nil, false)
			return
		}
		add(name, "ms", milliseconds(*limit), milliseconds(actual), actual <= *limit)
	}
	var p95, p99 time.Duration
	if s := sc.SuccessLatency; s != nil {
		p95, p99 = s.P95, s.P99
	}
	latency("max_success_p95", t.MaxSuccessP95, p95)
	latency("max_success_p99", t.MaxSuccessP99, p99)
	if limit := t.MinSuccessful; limit != nil {
		add("min_successful", "count", *limit, sc.SuccessfulTotal, sc.SuccessfulTotal >= *limit)
	}
	return result
}

func (c ThresholdCheck) String() string {
	suffix := ""
	switch c.Unit {
	case "pct":
		suffix = "%"
	case "ms":
		suffix = "ms"
	}
	actual := "N/A"
	if c.Actual != nil {
		actual = fmt.Sprint(c.Actual) + suffix
	}
	return fmt.Sprintf("%s actual=%s limit=%v%s", c.Name, actual, c.Limit, suffix)
}

// ThresholdError collects all violations in configuration order, even when
// reporting and logging are disabled.
func (r *RunResult) ThresholdError() error {
	if r == nil {
		return nil
	}
	var failures []error
	for i, sc := range r.Scenarios {
		for _, check := range sc.Thresholds.Checks {
			if check.Passed != nil && !*check.Passed {
				failures = append(failures, fmt.Errorf("scenario %d (%s): threshold failed: %s (errors=%d/%d, successful=%d)", i+1, sc.Name, check, sc.ErrCount, sc.QueriesTotal, sc.SuccessfulTotal))
			}
		}
	}
	return errors.Join(failures...)
}
