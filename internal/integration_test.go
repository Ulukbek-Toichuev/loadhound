/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The CI job supplies disposable databases. Keep the data on a single
// connection so the temporary table disappears when the test closes it.
func TestDatabaseIntegration(t *testing.T) {
	for _, tc := range []struct{ driver, variable, param, sleep string }{
		{"postgres", "LOADHOUND_TEST_POSTGRES_DSN", "$1", "pg_sleep"},
		{"mysql", "LOADHOUND_TEST_MYSQL_DSN", "?", "SLEEP"},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			dsn := os.Getenv(tc.variable)
			if dsn == "" {
				t.Skipf("set %s for integration tests", tc.variable)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cfg := &DbConfig{Driver: tc.driver, Dsn: dsn, ConnPoolCfg: &ConnPoolCfg{MaxOpenConnections: 1, MaxIdleConnections: 1}}
			client, err := NewSQLClient(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			require.NoError(t, client.ExecContext(ctx, "CREATE TEMPORARY TABLE loadhound_test_rows (n INTEGER)").Err)
			for _, op := range []struct {
				query          string
				read, affected int64
			}{
				{"INSERT INTO loadhound_test_rows (n) VALUES (" + tc.param + ")", 0, 1},
				{"SELECT n FROM loadhound_test_rows WHERE n=" + tc.param, 1, 0},
			} {
				plan, err := compileStatement(&StatementConfig{Query: op.query, Args: "randIntRange 1 2"}, ".")
				require.NoError(t, err)
				stmt, err := plan.bind(ctx, client, 0, 0)
				require.NoError(t, err)
				result := stmt.Fn(ctx)
				require.NoError(t, stmt.Close())
				require.NoError(t, result.Err)
				require.Equal(t, op.read, result.RowsRead)
				require.Equal(t, op.affected, result.RowsAffected)
			}
			updated := client.ExecContext(ctx, "UPDATE loadhound_test_rows SET n=2")
			require.NoError(t, updated.Err)
			require.EqualValues(t, 1, updated.RowsAffected)
			rows := client.QueryContext(ctx, "SELECT n FROM loadhound_test_rows WHERE n=2")
			require.NoError(t, rows.Err)
			require.EqualValues(t, 1, rows.RowsRead)
			require.Zero(t, rows.RowsAffected)
			timeout, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			require.Error(t, client.QueryContext(timeout, "SELECT "+tc.sleep+"(5)").Err)
			require.ErrorIs(t, timeout.Err(), context.DeadlineExceeded)

			for _, mode := range []string{"direct", "prepared"} {
				t.Run(mode, func(t *testing.T) {
					value, args := "5", ""
					if mode == "prepared" {
						value, args = tc.param, "randIntRange 5 6"
					}
					query := fmt.Sprintf("SELECT %s(%s)", tc.sleep, value)
					checkTimeoutRecovery(t, ctx, client, tc.driver, query, args)
				})
			}

			a := &ScenarioConfig{Threads: 2, Iterations: 3, StatementConfig: &StatementConfig{Query: "SELECT 1"}}
			b := &ScenarioConfig{Threads: 2, Iterations: 3, StatementConfig: &StatementConfig{Query: "SELECT 1 WHERE 1=" + tc.param, Args: "randIntRange 1 2"}}
			a.Thresholds = limitsForTest(0, time.Minute, time.Minute, 6)
			b.Thresholds = limitsForTest(0, time.Minute, time.Minute, 6)
			run := &RunConfig{DbConfig: cfg, WorkflowConfig: &WorkflowConfig{Scenarios: []*ScenarioConfig{a, b}}, OutputConfig: &OutputConfig{ReportConfig: &ReportConfig{}}}
			logger := zerolog.Nop()
			result, err := NewWorkflow(mustPlan(t, run), &logger).Run(ctx)
			require.NoError(t, err)
			require.Len(t, result.Scenarios, 2)
			for _, sc := range result.Scenarios {
				require.Equal(t, "completed", sc.Status)
				require.Equal(t, "passed", sc.Thresholds.Status)
				require.EqualValues(t, 6, sc.QueriesTotal)
				require.EqualValues(t, 6, sc.RowsAffectedTotal)
				require.EqualValues(t, 6, sc.RowsRead)
				require.Zero(t, sc.RowsAffected)
				require.EqualValues(t, 6, sc.SuccessLatency.Count)
			}
		})
	}
}

// The pool belongs to the integration test. Keep its real DSN out of the
// fixture and let the driver replace the physical connection on cancellation.
func checkTimeoutRecovery(t *testing.T, ctx context.Context, client *SQLClient, driver, query, args string) {
	t.Helper()
	plan, err := loadTOML(t, fmt.Sprintf(`[db]
driver = %q
dsn = "provided-by-test"
[[workflow.scenarios]]
name = "slow"
threads = 1
iterations = 1
query_timeout = "200ms"
[workflow.scenarios.statement]
query = %q
args = %q
[workflow.scenarios.thresholds]
max_failed_rate_pct = 0
max_success_p99 = "1s"
`, driver, query, args))
	require.NoError(t, err)
	logger := zerolog.Nop()
	scenarios, err := initScenarios(ctx, &logger, plan.scenarios, client)
	require.NoError(t, err)
	result, runErr := NewWorkflow(plan, &logger).runScenarios(ctx, client, scenarios)
	require.NoError(t, closeScenarios(scenarios))
	require.ErrorContains(t, runErr, "all 1 queries failed")
	require.NoError(t, ctx.Err())
	r := result.Scenarios[0]
	require.EqualValues(t, 1, r.QueriesTotal)
	require.EqualValues(t, 1, r.ErrCount)
	require.EqualValues(t, 1, r.TimeoutsTotal)
	require.Equal(t, "iterations", r.StopReason)
	require.Nil(t, r.SuccessLatency)
	require.Equal(t, "not_evaluated", r.Thresholds.Status)
	require.Nil(t, r.Thresholds.Checks[1].Actual)
	require.NoError(t, result.ThresholdError())

	next := client.QueryContext(ctx, "SELECT 1")
	require.NoError(t, next.Err)
	require.False(t, next.TimedOut)
	require.EqualValues(t, 1, next.RowsRead)
}
