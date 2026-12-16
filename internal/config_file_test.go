/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const validTOML = `[db]
driver="postgres"
dsn="example"
[db.conn_pool]
max_open_connections=2
conn_max_life_time="1m"
[[workflow.scenarios]]
name="read"
iterations=1
threads=1
[workflow.scenarios.statement]
query="SELECT 1"
[output.log]
to_console=true
`

func loadTOML(t *testing.T, data string) (*ExecutionPlan, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.toml")
	require.NoError(t, os.WriteFile(path, []byte(data), 0600))
	return LoadExecutionPlan(path)
}

func TestSampleConfig(t *testing.T) {
	cfg, err := LoadExecutionPlan(filepath.Join("..", "simple-test-example.toml"))
	require.NoError(t, err)
	require.Equal(t, time.Minute, cfg.db.ConnPoolCfg.ConnMaxLifeTime)
	require.Equal(t, time.Minute, cfg.db.ConnPoolCfg.ConnMaxIdleTime)
	require.Equal(t, 2, cfg.scenarios[0].cfg.Threads)
	require.Equal(t, time.Second, cfg.scenarios[0].cfg.Pacing)
}

func TestTOMLValidation(t *testing.T) {
	for _, tc := range []struct{ old, replace, expected string }{
		{"iterations=1", "iterations=-1", "negative"},
		{"iterations=1", "duration=\"-1s\"", "negative"},
		{"iterations=1", "duration=\"1s\"\niterations=-1", "negative"},
		{"threads=1", "threads=1\nramp_up=\"-1s\"", "negative"},
		{"threads=1", "threads=1\npacing=\"-1s\"", "negative"},
		{"threads=1", "threads=1\nquery_timeout=\"-1ms\"", "scenario 1 (read): query_timeout cannot be negative"},
		{"threads=1", "threads=1\nquery_timeout=\"1week\"", "query_timeout"},
		{"query=", "query_timeout=\"1s\"\nquery=", "workflow.scenarios.statement.query_timeout"},
		{"threads=1", "threads=1\nthreds=2", "threds"},
		{"max_open_connections=2", "max_open_connections=-1", "negative"},
		{"max_open_connections=2", "max_idle_connections=-1", "negative"},
		{"max_open_connections=2", "conn_max_idle_time=\"-1m\"", "negative"},
		{"conn_max_life_time", "typo", "typo"},
		{"max_open_connections=2", "conn_max_lifetime=\"1m\"", "only one"},
		{"SELECT 1", "   ", "query is empty"},
		{"SELECT 1", "-- comment", "unknown query type"},
		{"query=", "args=\"invalidFunc\"\nquery=", "unknown function"},
		{"threads=1", "threads=1\nreport.queries_total=3", "unknown configuration"},
	} {
		t.Run(tc.replace, func(t *testing.T) {
			_, err := loadTOML(t, strings.Replace(validTOML, tc.old, tc.replace, 1))
			require.ErrorContains(t, err, tc.expected)
		})
	}
	_, err := LoadExecutionPlan("")
	require.ErrorContains(t, err, "-run")
	cfg, err := loadTOML(t, strings.Replace(validTOML, "conn_max_life_time", "conn_max_lifetime", 1))
	require.NoError(t, err)
	require.Equal(t, time.Minute, cfg.db.ConnPoolCfg.ConnMaxLifeTime)
	require.Equal(t, "info", cfg.OutputConfig().LogConfig.Level)
}

func TestExplicitZeroIdleConnections(t *testing.T) {
	for _, tc := range []struct {
		setting string
		idle    int
	}{
		{"max_idle_connections=0", 0}, {"max_open_connections=2", 1},
	} {
		cfg, err := loadTOML(t, strings.Replace(validTOML, "max_open_connections=2", tc.setting, 1))
		require.NoError(t, err)
		dbCfg, _ := newTestDB()
		dbCfg.ConnPoolCfg = cfg.db.ConnPoolCfg
		db, err := NewSQLClient(context.Background(), dbCfg)
		require.NoError(t, err)
		require.Equal(t, tc.idle, db.DB.Stats().Idle)
		require.NoError(t, db.Close())
	}
}

func TestSQLFileRelativeToConfig(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config.toml")
	query := filepath.Join(dir, "read.sql")
	data := strings.Replace(validTOML, "query=\"SELECT 1\"", "path_to_query=\"read.sql\"", 1)
	require.NoError(t, os.WriteFile(config, []byte(data), 0600))
	_, err := LoadExecutionPlan(config)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(query, []byte(" \n "), 0600))
	_, err = LoadExecutionPlan(config)
	require.ErrorContains(t, err, "query is empty")
	const sql = "-- read a row\nSELECT 1"
	require.NoError(t, os.WriteFile(query, []byte(sql), 0600))
	cfg, err := LoadExecutionPlan(config)
	require.NoError(t, err)
	require.Empty(t, cfg.scenarios[0].cfg.StatementConfig.Query)
	require.Equal(t, sql, cfg.scenarios[0].statement.query)
}
