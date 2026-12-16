package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const fixtureDir = "internal/testdata/v0.2.1"

// Invoke the real main with its own working directory and driver registry.
func cliProcess(t *testing.T, dir string, wantCode int, args ...string) string {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCLIExitCodes$", "--") // #nosec G204 -- own test executable, test arguments only.
	cmd.Args = append(cmd.Args, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "LOADHOUND_CLI_HELPER=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err())
	if wantCode == 0 {
		require.NoError(t, err, "%s", output)
	} else {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", output)
		require.Equal(t, wantCode, exit.ExitCode(), "%s", output)
	}
	return string(output)
}

func TestCLIExitCodes(t *testing.T) {
	if os.Getenv("LOADHOUND_CLI_HELPER") == "1" {
		sql.Register("cli-test", cliDriver{})
		os.Args = append([]string{"loadhound"}, os.Args[3:]...)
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
			require.Contains(t, output, "N/A")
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
