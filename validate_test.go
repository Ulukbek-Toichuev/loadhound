/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const offlineConfig = `[db]
driver = "cli-test"
dsn = "private-dsn-marker"

[[workflow.scenarios]]
name = "read"
threads = 4
iterations = 250
query_timeout = "1.5s"
[workflow.scenarios.statement]
query = "SELECT private_sql_marker"
args = "randIntRange 12 34"
[workflow.scenarios.thresholds]
max_failed_rate_pct = 0
max_success_p95 = "250ms"
max_success_p99 = "750ms"
min_successful = 1000

[[workflow.scenarios]]
name = "write"
threads = 2
duration = "20s"
pacing = "500ms"
ramp_up = "2s"
[workflow.scenarios.statement]
query = "UPDATE widgets SET size=1"

[output.report]
to_file = true
to_console = true
[output.log]
to_file = true
to_console = true
level = "debug"
`

func TestValidateOfflineCLI(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "test.toml")
	require.NoError(t, os.WriteFile(config, []byte(offlineConfig), 0600))
	out := cliProcess(t, dir, 0, "-validate", "test.toml")
	for _, text := range []string{
		"Configuration valid (offline)", "Driver: cli-test", "Scenarios: 2",
		"thresholds: max_failed_rate_pct=0  max_success_p95=250ms  max_success_p99=750ms  min_successful=1000",
		`1. "read"  threads=4  iterations=250 per thread  planned_attempts=1000`,
		`2. "write"  threads=2  duration=20s  pacing=500ms  ramp_up=2s`,
		"query_timeout=1.5s  operation=query  prepared=true", "query_timeout=0s  operation=exec  prepared=false",
	} {
		require.Contains(t, out, text)
	}
	require.Equal(t, 1, strings.Count(out, "planned_attempts="))
	for _, private := range []string{"private-dsn-marker", "private_sql_marker", "UPDATE widgets", "randIntRange", "LoadHound started", "LoadHound Report"} {
		require.NotContains(t, out, private)
	}
	invalid := strings.Replace(offlineConfig, `query = "UPDATE widgets SET size=1"`, `path_to_query = "absent.sql"`, 1)
	require.NoError(t, os.WriteFile(config, []byte(invalid), 0600))
	for _, flag := range []string{"-validate", "-run"} {
		out = cliProcess(t, dir, 1, flag, "test.toml")
		require.Contains(t, out, "scenario 2 (write): statement.path_to_query")
		require.Contains(t, out, "absent.sql")
		require.NotContains(t, out, "Configuration valid")
		require.NotContains(t, out, "private-dsn-marker")
	}
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, "test.toml", files[0].Name())
}

func TestValidateAndRunShareLocalErrors(t *testing.T) {
	registerCLI.Do(func() { sql.Register("cli-test", cliDriver{}) })
	before := cliOpens.Load()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.toml")
	require.NoError(t, os.WriteFile(path, []byte(offlineConfig), 0600))
	require.NoError(t, run([]string{"-validate", path}))
	require.Equal(t, before, cliOpens.Load())

	require.NoError(t, os.WriteFile(filepath.Join(dir, "empty.sql"), []byte(" \t\n"), 0600))
	for _, tc := range []struct{ old, replace, want string }{
		{"cli-test", "driver-that-does-not-exist", "db.driver"},
		{"private-dsn-marker", "", "dsn"},
		{"threads = 2", "threads = 0", "scenario 2 (write): threads"},
		{"iterations = 250", "iteratons = 250", "iteratons"},
		{`query_timeout = "1.5s"`, `query_timeout = "-1ns"`, "scenario 1 (read): query_timeout cannot be negative"},
		{`query_timeout = "1.5s"`, `query_timeout = "soon"`, "query_timeout"},
		{"query_timeout", "query_timout", "query_timout"},
		{"debug", "bogus", "output.log.level"},
		{"max_failed_rate_pct = 0", "max_failed_rate_pct = nan", "scenario 1 (read): thresholds.max_failed_rate_pct"},
		{"min_successful = 1000", "min_successful = 1001", "scenario 1 (read): thresholds.min_successful"},
		{"max_success_p95", "max_sucess_p95", "max_sucess_p95"},
		{"randIntRange 12 34", "randIntRange 12 12", "scenario 1 (read): statement.args"},
		{"SELECT private_sql_marker", "-- unknown", "scenario 1 (read): statement.query"},
		{`query = "UPDATE widgets SET size=1"`, `path_to_query = "empty.sql"`, "query is empty"},
		{"duration = \"20s\"", "duration = \"-2s\"", "scenario 2 (write): duration"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			invalid := strings.Replace(offlineConfig, tc.old, tc.replace, 1)
			require.NotEqual(t, offlineConfig, invalid)
			require.NoError(t, os.WriteFile(path, []byte(invalid), 0600))
			check := run([]string{"-validate", path})
			exec := run([]string{"-run", path})
			require.ErrorContains(t, check, tc.want)
			require.EqualError(t, exec, check.Error())
			require.NotContains(t, check.Error(), "private-dsn-marker")
			require.NotContains(t, check.Error(), "private_sql_marker")
			require.Equal(t, before, cliOpens.Load())
		})
	}
}

func TestValidateFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-run", "a", "-validate", "b"}, {"-validate=a", "-run=b"},
		{"-validate=", "-run", "a"}, {"-version", "-validate", "a"},
	} {
		require.ErrorContains(t, run(args), "mutually exclusive")
	}
	require.ErrorContains(t, run([]string{"-validate"}), "needs an argument")
	require.ErrorContains(t, run([]string{"-validate="}), "missing configuration file")
	require.ErrorContains(t, run([]string{"-validate", "a", "extra"}), "unexpected argument")
}
