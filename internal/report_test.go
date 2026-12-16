/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func useTempWorkingDir(t *testing.T) string {
	t.Helper()
	// Files are created in the process working directory. Keep this test serial.
	cwd, err := os.Getwd()
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { require.NoError(t, os.Chdir(cwd)) })
	return dir
}

func TestReportAndLogFiles(t *testing.T) {
	dir := useTempWorkingDir(t)
	sc := &ScenarioConfig{Threads: 1, Iterations: 2, StatementConfig: &StatementConfig{Query: "SELECT 123456789"}}
	cfg, _ := testWorkflow(sc)
	cfg.OutputConfig.LogConfig = &LogConfig{ToFile: true}
	cfg.OutputConfig.ReportConfig.ToFile = true
	cfg.DbConfig.ConnPoolCfg = &ConnPoolCfg{ConnMaxLifeTime: time.Minute}
	plan := mustPlan(t, cfg)
	oldLevel := zerolog.GlobalLevel()
	for i := 0; i < 2; i++ {
		logger, err := plan.NewLogger()
		require.NoError(t, err)
		require.Equal(t, zerolog.InfoLevel, logger.GetLevel())
		logger.Debug().Msg("hidden debug")
		result, err := NewWorkflow(plan, &logger.Logger).Run(context.Background())
		require.NoError(t, err)
		err = GenerateReport(result, cfg.OutputConfig)
		require.NoError(t, logger.Close())
		require.NoError(t, err)
	}
	require.Equal(t, oldLevel, zerolog.GlobalLevel())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	var logs, reports int
	for _, file := range files {
		name := file.Name()
		require.NotContains(t, name, ":")
		data, err := os.ReadFile(filepath.Clean(name))
		require.NoError(t, err)
		require.NotContains(t, string(data), cfg.DbConfig.Dsn)
		require.NotContains(t, string(data), sc.StatementConfig.Query)
		switch filepath.Ext(name) {
		case ".log":
			logs++
			require.Contains(t, string(data), "Database connection established")
			require.NotContains(t, string(data), "hidden debug")
		case ".json":
			reports++
			var doc struct {
				DB       map[string]any `json:"db"`
				Workflow struct {
					Scenarios []struct {
						Report Report `json:"report"`
					} `json:"scenarios"`
				} `json:"workflow"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			require.NotContains(t, doc.DB, "dsn")
			require.Len(t, doc.Workflow.Scenarios, 1)
			report := doc.Workflow.Scenarios[0].Report
			require.Equal(t, "completed", report.Status)
			require.EqualValues(t, 1, report.ThreadsTotal)
			require.EqualValues(t, 2, report.QueriesTotal)
			require.NotEmpty(t, report.P95)
		default:
			t.Fatalf("unexpected file: %s", name)
		}
	}
	require.Equal(t, 2, logs)
	require.Equal(t, 2, reports)
}

func TestLogLevelsAreLocal(t *testing.T) {
	before := zerolog.GlobalLevel()
	cfg, _ := testWorkflow(&ScenarioConfig{Threads: 1, Iterations: 1, StatementConfig: &StatementConfig{Query: "SELECT 1"}})
	cfg.OutputConfig = &OutputConfig{LogConfig: &LogConfig{Level: "debug", ToConsole: true}}
	logger, err := mustPlan(t, cfg).NewLogger()
	require.NoError(t, err)
	require.NoError(t, logger.Close())
	require.Equal(t, zerolog.DebugLevel, logger.GetLevel())
	require.Equal(t, before, zerolog.GlobalLevel())
	cfg.OutputConfig.LogConfig.Level = "bogus"
	_, err = buildExecutionPlan(cfg, ".")
	require.Error(t, err)
	cfg.OutputConfig = nil
	off, err := mustPlan(t, cfg).NewLogger()
	require.NoError(t, err)
	require.Equal(t, zerolog.Disabled, off.GetLevel())
	require.NoError(t, off.Close())
}
