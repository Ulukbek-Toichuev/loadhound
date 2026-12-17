/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/Ulukbek-Toichuev/loadhound/internal"
	"github.com/stretchr/testify/require"
)

// Exercise the shipped main and real drivers, without the test driver registry.
func TestCLIIntegration(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "loadhound.exe")
	built := false
	for _, tc := range []struct{ driver, variable, slow string }{
		{"postgres", "LOADHOUND_TEST_POSTGRES_DSN", "SELECT pg_sleep(0.02)"},
		{"mysql", "LOADHOUND_TEST_MYSQL_DSN", "SELECT SLEEP(0.02)"},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			dsn := os.Getenv(tc.variable)
			if dsn == "" {
				t.Skipf("set %s for integration tests", tc.variable)
			}
			if !built {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", exe, ".")
				out, err := build.CombinedOutput()
				require.NoError(t, err, "%s", out)
				built = true
			}

			dir := t.TempDir()
			run := func(code int, args ...string) (string, string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, exe, args...) // #nosec G204 -- binary built from this checkout.
				cmd.Dir = dir
				stdout, stderr := checkProcess(t, ctx, cmd, code)
				require.False(t, strings.Contains(stdout+stderr, dsn), "CLI printed the DSN")
				return stdout, stderr
			}
			out, _ := run(0, "-version")
			require.Equal(t, version, strings.TrimSpace(out))
			var config internal.RunConfig
			_, err := toml.DecodeFile(filepath.Join("examples", tc.driver+".toml"), &config)
			require.NoError(t, err)
			config.DbConfig.Dsn = dsn
			save := func() {
				t.Helper()
				data, err := toml.Marshal(config)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(dir, "test.toml"), data, 0600))
			}
			save()
			run(0, "-validate", "test.toml")

			// Keep the pass case independent of shared runner latency.
			ping, prepared := config.WorkflowConfig.Scenarios[0], config.WorkflowConfig.Scenarios[1]
			*prepared.Thresholds.MaxSuccessP95 = time.Hour
			*prepared.Thresholds.MaxSuccessP99 = time.Hour
			save()
			run(0, "-run", "test.toml")
			checkExampleReport(t, dir, dsn, tc.driver, "passed")

			// A deliberate server wait forces a violation even on a fast machine.
			ping.StatementConfig.Query = tc.slow
			limit := time.Millisecond
			ping.Thresholds.MaxSuccessP95 = &limit
			save()
			_, stderr := run(2, "-run", "test.toml")
			require.Contains(t, stderr, "scenario 1 (ping): threshold failed: max_success_p95")
			checkExampleReport(t, dir, dsn, tc.driver, "failed")

			config.OutputConfig = nil
			save()
			_, stderr = run(2, "-run", "test.toml")
			require.Contains(t, stderr, "max_success_p95")
			*ping.Thresholds.MinSuccessful = 11
			save()
			_, stderr = run(1, "-run", "test.toml")
			require.Contains(t, stderr, "min_successful")
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, files, 1)
		})
	}
}

func checkExampleReport(t *testing.T, dir, dsn, driver, status string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	data, err := os.ReadFile(filepath.Clean(paths[0]))
	require.NoError(t, err)
	require.False(t, strings.Contains(string(data), dsn), "JSON contains the DSN")
	checkExampleData(t, data, driver, status)
	require.NoError(t, os.Remove(paths[0]))
}

func checkExampleData(t *testing.T, data []byte, driver, status string) {
	t.Helper()
	var doc struct {
		Version  string `json:"loadhound_version"`
		Schema   int    `json:"schema_version"`
		DB       struct{ Driver string }
		Workflow struct {
			Scenarios []struct{ Report internal.Report }
		}
	}
	require.NoError(t, json.Unmarshal(data, &doc))
	require.Equal(t, version, doc.Version)
	require.Equal(t, 1, doc.Schema)
	require.Equal(t, driver, doc.DB.Driver)
	require.Len(t, doc.Workflow.Scenarios, 2)
	for i, want := range []int64{10, 100} {
		report := doc.Workflow.Scenarios[i].Report
		require.Equal(t, "completed", report.Status)
		require.Equal(t, want, report.QueriesTotal)
		require.Equal(t, want, report.Metrics.RowsRead)
		require.Equal(t, want, report.Metrics.SuccessfulTotal)
	}
	require.Equal(t, status, doc.Workflow.Scenarios[0].Report.Thresholds.Status)
	prepared := doc.Workflow.Scenarios[1].Report
	require.Equal(t, "passed", prepared.Thresholds.Status)
	require.Len(t, prepared.Thresholds.Checks, 4)
	require.Equal(t, "max_success_p99", prepared.Thresholds.Checks[2].Name)
	require.NotNil(t, prepared.Metrics.LatencySuccessMS.P99)
	require.Equal(t, *prepared.Metrics.LatencySuccessMS.P99, prepared.Thresholds.Checks[2].Actual)
}
