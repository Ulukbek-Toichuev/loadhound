/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShippedExamples(t *testing.T) {
	for _, tc := range []struct{ file, driver string }{
		{"simple-test-example.toml", "postgres"},
		{"examples/postgres.toml", "postgres"},
		{"examples/mysql.toml", "mysql"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			path, err := filepath.Abs(tc.file)
			require.NoError(t, err)
			dir := t.TempDir()
			out := cliProcess(t, dir, 0, "-validate", path)
			require.Contains(t, out, "Driver: "+tc.driver)
			require.Contains(t, out, "prepared=true")
			require.NotContains(t, out, "127.0.0.1")
			if tc.file == "simple-test-example.toml" {
				require.Contains(t, out, "duration=15s")
				require.NotContains(t, out, "thresholds:")
			} else {
				require.Contains(t, out, "Scenarios: 2")
				require.Contains(t, out, "planned_attempts=10 ")
				require.Contains(t, out, "planned_attempts=100 ")
				require.Contains(t, out, "query_timeout=5s")
				require.Contains(t, out, "max_failed_rate_pct=1  max_success_p95=250ms  max_success_p99=750ms  min_successful=99")
			}
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestReadmeQuickStart(t *testing.T) {
	data, err := os.ReadFile("README.md")
	require.NoError(t, err)
	doc := strings.ReplaceAll(string(data), "\r\n", "\n")
	_, rest, ok := strings.Cut(doc, "```toml\n")
	require.True(t, ok)
	config, _, ok := strings.Cut(rest, "\n```")
	require.True(t, ok)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "smoke.toml"), []byte(config), 0600))
	plan := cliProcess(t, dir, 0, "-validate", "smoke.toml")
	require.Contains(t, plan, "planned_attempts=10 ")
	require.Contains(t, doc, strings.TrimSpace(plan))
}

func TestShippedReport(t *testing.T) {
	data, err := os.ReadFile("examples/report.json")
	require.NoError(t, err)
	checkExampleData(t, data, "mysql", "passed")
	for _, value := range []string{`"dsn"`, "127.0.0.1", "SELECT ", "password"} {
		require.NotContains(t, string(data), value)
	}
}
