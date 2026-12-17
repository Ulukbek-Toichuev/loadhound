package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Ulukbek-Toichuev/loadhound/internal"
	"github.com/stretchr/testify/require"
)

const fixtureDir = "internal/testdata/v0.2.1"

// Invoke the real main with its own working directory and driver registry.
func cliProcess(t *testing.T, dir string, wantCode int, args ...string) string {
	t.Helper()
	stdout, stderr := cliStreams(t, dir, wantCode, nil, args...)
	return stdout + stderr
}

func cliStreams(t *testing.T, dir string, wantCode int, env []string, args ...string) (string, string) {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCLIExitCodes$", "--") // #nosec G204 -- own test executable, test arguments only.
	cmd.Args = append(cmd.Args, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "LOADHOUND_CLI_HELPER=1")
	cmd.Env = append(cmd.Env, env...)
	return checkProcess(t, ctx, cmd, wantCode)
}

func checkProcess(t *testing.T, ctx context.Context, cmd *exec.Cmd, wantCode int) (string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	output := stdout.String() + stderr.String()
	require.NoError(t, ctx.Err())
	if wantCode == 0 {
		require.NoError(t, err, "%s", output)
	} else {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", output)
		require.Equal(t, wantCode, exit.ExitCode(), "%s", output)
	}
	return stdout.String(), stderr.String()
}

func TestCLIExitCodes(t *testing.T) {
	if os.Getenv("LOADHOUND_CLI_HELPER") == "1" {
		sql.Register("cli-test", cliDriver{})
		os.Args = append([]string{"loadhound"}, os.Args[3:]...)
		if os.Getenv("LOADHOUND_TEST_REPORT_ERROR") == "1" {
			// The config is a regular file, so creating a file below it fails on every OS.
			os.Exit(cli(os.Args[1:], func(*internal.RunResult, *internal.OutputConfig) error {
				return os.WriteFile(filepath.Join("test.toml", "report.json"), nil, 0600)
			}))
		}
		main()
		return
	}
	fixture, err := os.ReadFile(filepath.Join(fixtureDir, "report.toml"))
	require.NoError(t, err)
	const config = `[db]
driver="cli-test"
dsn="local"
[[workflow.scenarios]]
threads=1
iterations=2
[workflow.scenarios.statement]
query="DELETE FROM %s"
`
	for _, tc := range []struct {
		name, toml string
		code       int
		message    string
	}{
		{"success", fmt.Sprintf(config, "ok"), 0, ""},
		{"partial without output", fmt.Sprintf(config, "partial"), 0, ""},
		{"failed without output", fmt.Sprintf(config, "failing"), 1, "all 2 queries failed"},
		{"invalid config", "[db", 1, "toml"},
		{"mixed with empty scenario", string(fixture), 1, "scenario 3 (no samples): no queries executed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "test.toml"), []byte(tc.toml), 0600))
			output := cliProcess(t, dir, tc.code, "-run", "test.toml")
			if tc.message != "" {
				require.Contains(t, output, tc.message)
			}
			files, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
			require.NoError(t, err)
			if tc.toml != string(fixture) {
				require.Empty(t, files)
				return
			}
			for _, status := range []string{"completed_with_errors", "completed", "empty"} {
				require.Contains(t, output, "status: "+status)
			}
			require.Contains(t, output, "all attempts (n=3)")
			require.Contains(t, output, "successful attempts (n=2)")
			require.Contains(t, output, "successful attempts (n=0): N/A")
			require.Contains(t, output, "p99:")
			require.Contains(t, output, "rows read:")
			require.Contains(t, output, "rows affected:")
			require.Equal(t, 1, strings.Count(output, "pool waits:"))
			require.NotContains(t, output, "private-test-marker")
			require.NotContains(t, output, "DELETE FROM")
			require.Len(t, files, 1)
			checkLegacyReport(t, files[0])
		})
	}
}

// Keep the full JSON shape, including nulls, empty arrays and string percentages.
// Check wall-clock fields for type and format before replacing their values.
func checkLegacyReport(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Clean(path))
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(data, &doc))
	require.NotContains(t, string(data), "private-test-marker")
	require.NotContains(t, string(data), "DELETE FROM")
	require.Equal(t, float64(1), doc["schema_version"])
	require.Equal(t, version, doc["loadhound_version"])
	pool, ok := doc["pool"].(map[string]any)
	require.True(t, ok)
	for _, k := range []string{"wait_count", "wait_duration_ms"} {
		value, ok := pool[k].(float64)
		require.True(t, ok, k)
		require.GreaterOrEqual(t, value, 0.0)
	}
	delete(doc, "schema_version")
	delete(doc, "loadhound_version")
	delete(doc, "pool")
	workflow, ok := doc["workflow"].(map[string]any)
	require.True(t, ok)
	scenarios, ok := workflow["scenarios"].([]any)
	require.True(t, ok)
	require.Len(t, scenarios, 3)
	for _, entry := range scenarios {
		scenario, ok := entry.(map[string]any)
		require.True(t, ok)
		report, ok := scenario["report"].(map[string]any)
		require.True(t, ok)
		checkNumericReport(t, report)
		require.Equal(t, map[string]any{"status": "not_configured", "checks": []any{}}, report["thresholds"])
		delete(report, "thresholds")
		delete(report, "metrics")
		delete(report, "stop_reason")
		delete(report, "p99_resp_time")
		qps, ok := report["qps"].(string)
		require.True(t, ok)
		require.Regexp(t, `^[0-9]+\.[0-9]{2}$`, qps)
		fields := []string{"scenario_duration"}
		if report["status"] != "empty" {
			report["qps"] = "<qps>"
			fields = append(fields, "min_resp_time", "max_resp_time", "p50_resp_time", "p90_resp_time", "p95_resp_time")
		}
		for _, field := range fields {
			value, ok := report[field].(string)
			require.True(t, ok, "%s", field)
			elapsed, err := time.ParseDuration(value)
			require.NoError(t, err)
			require.GreaterOrEqual(t, elapsed, time.Duration(0))
			report[field] = "<duration>"
		}
	}
	expected, err := os.ReadFile(filepath.Join(fixtureDir, "report.json"))
	require.NoError(t, err)
	normalized, err := json.Marshal(doc)
	require.NoError(t, err)
	require.JSONEq(t, string(expected), string(normalized))
}

// Validate each addition before comparing the remaining fields with v0.2.1.
func checkNumericReport(t *testing.T, report map[string]any) {
	t.Helper()
	m, ok := report["metrics"].(map[string]any)
	require.True(t, ok)
	total, ok := report["queries_total"].(float64)
	require.True(t, ok)
	failed, ok := report["err_total"].(float64)
	require.True(t, ok)
	success := total - failed
	require.Equal(t, success, m["successful_total"])
	require.Equal(t, 0.0, m["timeouts_total"])
	require.Equal(t, success, m["rows_affected"])
	require.Equal(t, 0.0, m["rows_read"])
	duration, err := time.ParseDuration(fmt.Sprint(report["scenario_duration"]))
	require.NoError(t, err)
	require.Equal(t, float64(duration)/1e6, m["duration_ms"])
	var qps float64
	if duration > 0 {
		qps = total / duration.Seconds()
	}
	require.Equal(t, qps, m["qps"])
	require.Equal(t, fmt.Sprintf("%.2f", qps), report["qps"])
	if total == 0 {
		require.Equal(t, "duration", report["stop_reason"])
		for _, k := range []string{"success_rate_pct", "failed_rate_pct"} {
			require.Contains(t, m, k)
			require.Nil(t, m[k])
		}
	} else {
		require.Equal(t, "iterations", report["stop_reason"])
		require.InDelta(t, success/total*100, m["success_rate_pct"], 1e-12)
		require.InDelta(t, failed/total*100, m["failed_rate_pct"], 1e-12)
	}
	for key, count := range map[string]float64{"latency_all_ms": total, "latency_success_ms": success} {
		dist, ok := m[key].(map[string]any)
		require.True(t, ok, key)
		require.Equal(t, count, dist["count"])
		for _, k := range []string{"min", "max", "p50", "p90", "p95", "p99"} {
			require.Contains(t, dist, k)
			if count == 0 {
				require.Nil(t, dist[k])
				continue
			}
			value, ok := dist[k].(float64)
			require.True(t, ok, k)
			require.GreaterOrEqual(t, value, 0.0)
			if key == "latency_all_ms" {
				elapsed, err := time.ParseDuration(fmt.Sprint(report[k+"_resp_time"]))
				require.NoError(t, err)
				require.Equal(t, float64(elapsed)/1e6, value)
			}
		}
	}
	require.Contains(t, report, "p99_resp_time")
	if total == 0 {
		require.Nil(t, report["p99_resp_time"])
	}
}

func TestCLIQueryTimeout(t *testing.T) {
	const config = `[db]
driver="cli-test"
dsn="local"
[[workflow.scenarios]]
threads=1
iterations=2
query_timeout="50ms"
[workflow.scenarios.statement]
query="DELETE FROM %s"
[output.report]
to_console=true
to_file=true
`
	for _, tc := range []struct {
		table, status  string
		timeouts, exit int
	}{
		{"timeout_once", "completed_with_errors", 1, 0},
		{"timeout_all", "failed", 2, 1},
	} {
		t.Run(tc.table, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "test.toml"), []byte(fmt.Sprintf(config, tc.table)), 0600))
			output := cliProcess(t, dir, tc.exit, "-run", "test.toml")
			require.Contains(t, output, "status: "+tc.status)
			require.Contains(t, output, fmt.Sprintf("query timeouts: %d", tc.timeouts))
			files, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			data, err := os.ReadFile(filepath.Clean(files[0]))
			require.NoError(t, err)
			var doc struct {
				Workflow struct {
					Scenarios []struct {
						QueryTimeout string `json:"query_timeout"`
						Report       struct {
							Status     string         `json:"status"`
							StopReason string         `json:"stop_reason"`
							Queries    int            `json:"queries_total"`
							Errors     int            `json:"err_total"`
							Metrics    map[string]any `json:"metrics"`
						} `json:"report"`
					} `json:"scenarios"`
				} `json:"workflow"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			require.Len(t, doc.Workflow.Scenarios, 1)
			sc := doc.Workflow.Scenarios[0]
			require.Equal(t, "50ms", sc.QueryTimeout)
			require.Equal(t, tc.status, sc.Report.Status)
			require.Equal(t, "iterations", sc.Report.StopReason)
			require.Equal(t, 2, sc.Report.Queries)
			require.Equal(t, tc.timeouts, sc.Report.Errors)
			require.Equal(t, float64(tc.timeouts), sc.Report.Metrics["timeouts_total"])
			require.Equal(t, float64(2-tc.timeouts), sc.Report.Metrics["successful_total"])
		})
	}
}

// Both processes write to the same directory, including on Windows.
func TestConcurrentCLIReports(t *testing.T) {
	dir := t.TempDir()
	cfg, err := filepath.Abs(filepath.Join(fixtureDir, "report.toml"))
	require.NoError(t, err)
	t.Run("writers", func(t *testing.T) {
		for i := range 2 {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				cliProcess(t, dir, 1, "-run", cfg)
			})
		}
	})
	files, err := filepath.Glob(filepath.Join(dir, "loadhound_report_*.json"))
	require.NoError(t, err)
	require.Len(t, files, 2)
	for _, path := range files {
		checkLegacyReport(t, path)
	}
}
