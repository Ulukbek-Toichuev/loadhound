/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Ulukbek-Toichuev/loadhound/internal"
	"github.com/stretchr/testify/require"
)

const ciConfig = `[db]
driver = "cli-test"
dsn = "private-dsn"
[[workflow.scenarios]]
name = "same"
threads = 2
iterations = 10
[workflow.scenarios.statement]
query = "DELETE FROM ok"
[workflow.scenarios.thresholds]
max_failed_rate_pct = 0

[[workflow.scenarios]]
name = "same"
threads = 4
iterations = 250
[workflow.scenarios.statement]
query = "DELETE FROM eleven_errors"
`

const ciThresholds = `[workflow.scenarios.thresholds]
max_failed_rate_pct = 1.0
max_success_p95 = "1h"
max_success_p99 = "2h"
min_successful = 950
`

const ciReport = `[output.report]
to_console = true
to_file = true
`

func runCI(t *testing.T, data string, code int, env ...string) (string, string, []internal.Report) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "test.toml"), []byte(data), 0600))
	stdout, stderr := cliStreams(t, dir, code, env, "-run", "test.toml")
	for _, s := range []string{stdout, stderr} {
		require.NotContains(t, s, "private-dsn")
		require.NotContains(t, s, "DELETE FROM")
	}
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	if !strings.Contains(data, "to_file = true") || len(env) > 0 {
		require.Len(t, files, 1)
		require.NotContains(t, stdout, "LoadHound Report")
		return stdout, stderr, nil
	}
	require.Len(t, files, 2)
	reports, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
	require.NoError(t, err)
	require.Len(t, reports, 1)
	raw, err := os.ReadFile(filepath.Clean(reports[0]))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private-dsn")
	require.NotContains(t, string(raw), "DELETE FROM")
	var doc struct {
		Workflow struct {
			Scenarios []struct {
				Report internal.Report `json:"report"`
			} `json:"scenarios"`
		} `json:"workflow"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	var results []internal.Report
	for _, sc := range doc.Workflow.Scenarios {
		results = append(results, sc.Report)
	}
	return stdout, stderr, results
}

func TestCIThresholdExitCodes(t *testing.T) {
	const failure = "scenario 2 (same): threshold failed: max_failed_rate_pct actual=1.1% limit=1%"
	t.Run("one additional error", func(t *testing.T) {
		out, stderr, reports := runCI(t, ciConfig+ciThresholds+ciReport, 2)
		require.Contains(t, stderr, failure)
		require.Contains(t, stderr, "errors=11/1000")
		require.Equal(t, 1, strings.Count(stderr, "threshold failed"))
		require.Contains(t, out, "thresholds: passed")
		require.Contains(t, out, "thresholds: failed")
		require.Contains(t, out, "passed  min_successful actual=989 limit=950")
		require.Len(t, reports, 2)
		require.Equal(t, "completed", reports[0].Status)
		require.EqualValues(t, 20, reports[0].QueriesTotal)
		require.Equal(t, "passed", reports[0].Thresholds.Status)
		r := reports[1]
		require.Equal(t, "completed_with_errors", r.Status)
		require.EqualValues(t, 1000, r.QueriesTotal)
		require.EqualValues(t, 11, r.ErrCount)
		require.Equal(t, "failed", r.Thresholds.Status)
		require.Len(t, r.Thresholds.Checks, 4)
		for i, name := range []string{"max_failed_rate_pct", "max_success_p95", "max_success_p99", "min_successful"} {
			check := r.Thresholds.Checks[i]
			require.Equal(t, name, check.Name)
			require.Equal(t, i > 0, *check.Passed)
		}
		require.Equal(t, 1.1, r.Thresholds.Checks[0].Actual)
		require.Equal(t, float64(989), r.Thresholds.Checks[3].Actual)
	})
	t.Run("exactly at the limit", func(t *testing.T) {
		_, stderr, rows := runCI(t, strings.Replace(ciConfig, "eleven_errors", "ten_errors", 1)+ciThresholds+ciReport, 0)
		require.Empty(t, stderr)
		require.EqualValues(t, 10, rows[1].ErrCount)
		require.Equal(t, "passed", rows[1].Thresholds.Status)
	})
	t.Run("silent output", func(t *testing.T) {
		_, stderr, _ := runCI(t, ciConfig+ciThresholds, 2)
		require.Contains(t, stderr, failure)
	})
	t.Run("no thresholds", func(t *testing.T) {
		input := strings.Replace(ciConfig, "[workflow.scenarios.thresholds]\nmax_failed_rate_pct = 0\n", "", 1)
		_, stderr, _ := runCI(t, input, 0)
		require.Empty(t, stderr)
	})
	t.Run("all violations", func(t *testing.T) {
		input := strings.Replace(ciConfig, "DELETE FROM ok", "DELETE FROM partial", 1)
		input += strings.Replace(ciThresholds, "950", "1000", 1)
		_, stderr, _ := runCI(t, input, 2)
		require.Contains(t, stderr, "scenario 1 (same): threshold failed")
		require.Contains(t, stderr, failure)
		require.Contains(t, stderr, "min_successful actual=989 limit=1000")
		require.Less(t, strings.Index(stderr, "scenario 1"), strings.Index(stderr, "scenario 2"))
	})
}

func TestCIOperationalFailureTakesPrecedence(t *testing.T) {
	const failure = "scenario 2 (same): threshold failed"
	t.Run("report write", func(t *testing.T) {
		_, stderr, _ := runCI(t, ciConfig+ciThresholds+ciReport, 1, "LOADHOUND_TEST_REPORT_ERROR=1")
		require.Contains(t, stderr, "write report")
		require.Contains(t, stderr, "report.json")
		require.Contains(t, stderr, failure)
	})
	t.Run("pool close", func(t *testing.T) {
		input := strings.Replace(ciConfig, "private-dsn", "close-error", 1)
		_, stderr, reports := runCI(t, input+ciThresholds+ciReport, 1)
		require.Contains(t, stderr, "synthetic close error")
		require.Contains(t, stderr, failure)
		require.Equal(t, "failed", reports[1].Thresholds.Status)
	})
	for _, tc := range []struct{ status, old, repl string }{
		{"failed", "DELETE FROM ok", "DELETE FROM failing"},
		{"empty", "iterations = 10", "duration = \"5ms\"\nramp_up = \"1h\""},
	} {
		t.Run(tc.status, func(t *testing.T) {
			input := strings.Replace(ciConfig, tc.old, tc.repl, 1)
			out, stderr, reports := runCI(t, input+ciThresholds+ciReport, 1)
			require.Contains(t, stderr, "scenario 1 (same)")
			require.Contains(t, stderr, failure)
			require.Equal(t, tc.status, reports[0].Status)
			require.Contains(t, out, "not_evaluated  max_failed_rate_pct")
			require.Equal(t, "not_evaluated", reports[0].Thresholds.Status)
			require.Nil(t, reports[0].Thresholds.Checks[0].Passed)
			require.Equal(t, "failed", reports[1].Thresholds.Status)
		})
	}
}
