/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestPlanCompilesSQLOnceAndBindsPerRun(t *testing.T) {
	db, driver := newTestDB()
	dir := t.TempDir()
	sqlPath := filepath.Join(dir, "lookup.sql")
	const query = "/* marker */ WITH x AS (SELECT 1) UPDATE widgets SET size=? RETURNING id"
	for _, tc := range []struct{ name, path string }{{"relative", "lookup.sql"}, {"absolute", sqlPath}} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(sqlPath, []byte(query), 0600))
			config := strings.Replace(validTOML, "postgres", db.Driver, 1)
			config = strings.Replace(config, "iterations=1", "iterations=3", 1)
			config = strings.Replace(config, `query="SELECT 1"`, fmt.Sprintf("path_to_query=%q\nargs=\"randIntRange 1 2\"", tc.path), 1)
			filename := filepath.Join(dir, "plan.toml")
			require.NoError(t, os.WriteFile(filename, []byte(config), 0600))
			opens, prepares := driver.opens.Load(), driver.prepares.Load()
			plan, err := LoadExecutionPlan(filename)
			require.NoError(t, err)
			require.Equal(t, opens, driver.opens.Load())
			require.Equal(t, prepares, driver.prepares.Load())
			stmt := plan.scenarios[0].statement
			require.Equal(t, query, stmt.query)
			require.Equal(t, "query", stmt.kind)
			require.Len(t, stmt.generators, 1)
			require.NotContains(t, plan.Summary(), "marker")
			require.NotContains(t, plan.Summary(), "lookup.sql")

			// Both files can change after loading. Binding must use the compiled inputs.
			require.NoError(t, os.WriteFile(filename, []byte("not TOML"), 0600))
			require.NoError(t, os.WriteFile(sqlPath, []byte("SELECT fail"), 0600))
			var generated atomic.Int64
			original := stmt.generators[0]
			stmt.generators[0] = func() any { generated.Add(1); return original() }
			logger := zerolog.Nop()
			w := NewWorkflow(plan, &logger)
			for i := int64(1); i <= 2; i++ {
				result, err := w.Run(context.Background())
				require.NoError(t, err)
				require.EqualValues(t, 3, result.Scenarios[0].RowsAffectedTotal)
				require.Equal(t, i*3, generated.Load())
				require.Equal(t, prepares+i, driver.prepares.Load())
				require.Equal(t, driver.prepares.Load(), driver.releases.Load())
				require.Equal(t, driver.opens.Load(), driver.closes.Load())
			}
		})
	}
}

func TestPlanOwnsItsInputs(t *testing.T) {
	cfg, d := testWorkflow(&ScenarioConfig{Name: "original", Threads: 1, Iterations: 2, QueryTimeout: time.Minute, StatementConfig: &StatementConfig{Query: "SELECT 1"}})
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{MaxOpenConnections: 2}
	cfg.OutputConfig.LogConfig = &LogConfig{Level: "warn", ToConsole: true}
	plan := mustPlan(t, cfg)
	saved := plan.Summary()
	cfg.DbConfig.Driver = "missing"
	cfg.DbConfig.ConnPoolCfg.MaxOpenConnections = 10
	cfg.WorkflowConfig.Scenarios[0].Iterations = 42
	cfg.WorkflowConfig.Scenarios[0].QueryTimeout = time.Nanosecond
	cfg.WorkflowConfig.Scenarios[0].StatementConfig.Query = "SELECT fail"
	cfg.WorkflowConfig.Scenarios[0].StatementConfig.Name = "changed"
	cfg.OutputConfig.LogConfig.Level = "invalid"
	cfg.OutputConfig.ReportConfig.ToFile = true
	out := plan.OutputConfig()
	require.Equal(t, "warn", out.LogConfig.Level)
	require.False(t, out.ReportConfig.ToFile)
	out.LogConfig.ToConsole = false
	out.ReportConfig.ToConsole = true
	require.False(t, plan.OutputConfig().ReportConfig.ToConsole)
	require.Equal(t, saved, plan.Summary())
	logger, err := plan.NewLogger()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, logger.Close()) })
	require.Equal(t, zerolog.WarnLevel, logger.GetLevel())
	result, err := NewWorkflow(plan, &logger.Logger).Run(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 2, d.attempts.Load())
	require.Equal(t, 2, result.ConnPool.MaxOpenConnections)
	require.Empty(t, result.Scenarios[0].settings.statementName)
	require.Equal(t, time.Minute, result.Scenarios[0].settings.queryTimeout)
}

func TestPlanAttemptCount(t *testing.T) {
	sc := &ScenarioConfig{Threads: 100000, Iterations: 100000, StatementConfig: &StatementConfig{Query: "SELECT 1"}}
	cfg, d := testWorkflow(sc)
	plan := mustPlan(t, cfg)
	require.Contains(t, plan.Summary(), "planned_attempts=10000000000")
	if strconv.IntSize == 64 {
		sc.Threads = 2
		sc.Iterations = math.MaxInt
		plan, err := buildExecutionPlan(cfg, ".")
		require.Nil(t, plan)
		require.ErrorContains(t, err, "threads * iterations")
	}
	require.Zero(t, d.opens.Load())
}

func TestPlanLocalValidation(t *testing.T) {
	plan, err := LoadExecutionPlan(filepath.Join(t.TempDir(), "missing.toml"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Nil(t, plan)

	cfg, d := testWorkflow(nil)
	plan, err = buildExecutionPlan(cfg, ".")
	require.ErrorContains(t, err, "scenario 1")
	require.Nil(t, plan)
	require.Zero(t, d.opens.Load())

	for _, tc := range []struct{ field, value, want string }{
		{"[db]", "[db", "toml"},
		{"postgres", "not-registered", "db.driver"},
		{"max_open_connections=2", "max_idle_connections=-1", "db.conn_pool.max_idle_connections"},
		{"conn_max_life_time=\"1m\"", "conn_max_life_time=\"-1m\"", "db.conn_pool.conn_max_life_time"},
		{"to_console=true", "level=\"bogus\"", "output.log.level"},
		{"threads=1", "threads=1\npacing=\"-1s\"", "scenario 1 (read): pacing"},
		{"threads=1", "threads=1\nramp_up=\"-1s\"", "scenario 1 (read): ramp_up"},
		{"query=\"SELECT 1\"", "query=\"SHOW TABLES\"\nargs=\"doesNotExist\"", "statement.args"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			plan, err := loadTOML(t, strings.Replace(validTOML, tc.field, tc.value, 1))
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, plan)
		})
	}
	for _, driver := range []string{"postgres", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			config := strings.Replace(validTOML, "postgres", driver, 1)
			config = strings.Replace(config, "iterations=1", `duration="25s"`, 1)
			plan, err := loadTOML(t, config)
			require.NoError(t, err)
			require.Contains(t, plan.Summary(), "Driver: "+driver)
			require.Contains(t, plan.Summary(), "duration=25s")
			require.NotContains(t, plan.Summary(), "planned_attempts")
		})
	}
}
