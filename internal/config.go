/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// RunConfig represents the top-level test configuration.
// It combines database, workflow, and output settings.
type RunConfig struct {
	DbConfig       *DbConfig       `toml:"db" json:"db"`
	WorkflowConfig *WorkflowConfig `toml:"workflow" json:"workflow"`
	OutputConfig   *OutputConfig   `toml:"output" json:"output"`
}

// DbConfig defines settings required to connect to the database.
type DbConfig struct {
	Driver      string       `toml:"driver" json:"driver"`       // e.g., "postgres"
	Dsn         string       `toml:"dsn" json:"-"`               // connection string
	ConnPoolCfg *ConnPoolCfg `toml:"conn_pool" json:"conn_pool"` // optional connection pool settings
}

// ConnPoolCfg contains optional connection pool settings for database clients.
type ConnPoolCfg struct {
	MaxOpenConnections int            `toml:"max_open_connections" json:"max_open_connections"`
	MaxIdleConnections int            `toml:"max_idle_connections" json:"max_idle_connections"`
	ConnMaxIdleTime    time.Duration  `toml:"conn_max_idle_time" json:"conn_max_idle_time"`
	ConnMaxLifeTime    time.Duration  `toml:"conn_max_life_time" json:"conn_max_life_time"`
	LegacyLifetime     *time.Duration `toml:"conn_max_lifetime" json:"-"` // Accepted for older example files.
	maxIdleSet         bool
}

func (cp *ConnPoolCfg) MarshalJSON() ([]byte, error) {
	type AliasCP ConnPoolCfg
	return json.Marshal(&struct {
		ConnMaxIdleTime string `json:"conn_max_idle_time"`
		ConnMaxLifeTime string `json:"conn_max_life_time"`
		*AliasCP
	}{
		ConnMaxIdleTime: cp.ConnMaxIdleTime.String(),
		ConnMaxLifeTime: cp.ConnMaxLifeTime.String(),
		AliasCP:         (*AliasCP)(cp),
	})
}

// WorkflowConfig holds a list of scenario configurations.
// Each scenario defines a unique load testing pattern.
type WorkflowConfig struct {
	Scenarios []*ScenarioConfig `toml:"scenarios" json:"scenarios"`
}

// ScenarioConfig defines one specific load testing scenario.
// Either Duration or Iterations must be set (but not both).
type ScenarioConfig struct {
	Name            string           `toml:"name" json:"name"`             // Scenario name
	Iterations      int              `toml:"iterations" json:"iterations"` // Number of iterations per thread
	Duration        time.Duration    `toml:"duration" json:"duration"`     // Total duration of the scenario
	Threads         int              `toml:"threads" json:"threads"`       // Number of concurrent threads
	Pacing          time.Duration    `toml:"pacing" json:"pacing"`         // Minimum interval between iteration starts
	RampUp          time.Duration    `toml:"ramp_up" json:"ramp_up"`       // Time to ramp from 0 to N threads
	StatementConfig *StatementConfig `toml:"statement" json:"statement"`   // SQL statement to execute
	Report          *Report          `toml:"-" json:"report"`
}

func (sc *ScenarioConfig) MarshalJSON() ([]byte, error) {
	type AliasSC ScenarioConfig
	return json.Marshal(&struct {
		Duration string `json:"duration"`
		Pacing   string `json:"pacing"`
		RampUp   string `json:"ramp_up"`
		*AliasSC
	}{
		Duration: sc.Duration.String(),
		Pacing:   sc.Pacing.String(),
		RampUp:   sc.RampUp.String(),
		AliasSC:  (*AliasSC)(sc),
	})
}

// StatementConfig holds the SQL query definition used by each scenario.
type StatementConfig struct {
	Name        string `toml:"name" json:"name"`                   // Optional label
	PathToQuery string `toml:"path_to_query" json:"path_to_query"` // Path to file which contains query
	Query       string `toml:"query" json:"-"`                     // SQL query text
	Args        string `toml:"args" json:"args"`                   // Optional arguments for parameterized queries
}

// OutputConfig specifies how test results are reported and logged.
type OutputConfig struct {
	ReportConfig *ReportConfig `toml:"report" json:"report"`
	LogConfig    *LogConfig    `toml:"log" json:"log"`
}

// ReportConfig defines whether the test report should be printed to console, written to file, or both.
type ReportConfig struct {
	ToFile    bool `toml:"to_file" json:"to_file"`
	ToConsole bool `toml:"to_console" json:"to_console"`
}

// LogConfig defines logging behavior and destination.
type LogConfig struct {
	Level     string `toml:"level" json:"level"`           // "trace", "debug", "info", "error"....
	ToFile    bool   `toml:"to_file" json:"to_file"`       // Write logs to file
	ToConsole bool   `toml:"to_console" json:"to_console"` // Print logs to console
}

func GetConfig(path string) (*RunConfig, error) {
	var cfg RunConfig
	if err := readConfigFile(path, &cfg); err != nil {
		return nil, err
	}
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}

	for i, sc := range cfg.WorkflowConfig.Scenarios {
		stmt := sc.StatementConfig
		if stmt.PathToQuery != "" {
			filename := stmt.PathToQuery
			if !filepath.IsAbs(filename) {
				filename = filepath.Join(filepath.Dir(path), filename)
			}
			data, err := os.ReadFile(filepath.Clean(filename))
			if err != nil {
				return nil, fmt.Errorf("scenario %d (%s): %w", i+1, sc.Name, err)
			}
			stmt.Query = string(data)
		}
		if strings.TrimSpace(stmt.Query) == "" {
			return nil, fmt.Errorf("scenario %d (%s): query is empty", i+1, sc.Name)
		}
		if DetectQueryType(stmt.Query) == "unknown" {
			return nil, fmt.Errorf("scenario %d (%s): unknown query type", i+1, sc.Name)
		}
		if stmt.Args != "" {
			if _, err := GetGenerators(stmt.Args); err != nil {
				return nil, fmt.Errorf("scenario %d (%s): %w", i+1, sc.Name, err)
			}
		}
	}
	return &cfg, nil
}

func readConfigFile(path string, out *RunConfig) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("missing configuration file: use -run <file.toml>")
	}
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return err
	}
	meta, err := toml.Decode(string(data), out)
	if err != nil {
		return err
	}
	if unknown := meta.Undecoded(); len(unknown) > 0 {
		return fmt.Errorf("unknown configuration key %q", unknown[0].String())
	}
	if out.DbConfig != nil && out.DbConfig.ConnPoolCfg != nil {
		pool := out.DbConfig.ConnPoolCfg
		pool.maxIdleSet = meta.IsDefined("db", "conn_pool", "max_idle_connections")
		if pool.LegacyLifetime != nil {
			if meta.IsDefined("db", "conn_pool", "conn_max_life_time") {
				return errors.New("specify only one of conn_max_life_time and conn_max_lifetime")
			}
			pool.ConnMaxLifeTime = *pool.LegacyLifetime
			pool.LegacyLifetime = nil
		}
	}
	if out.OutputConfig != nil && out.OutputConfig.LogConfig != nil && out.OutputConfig.LogConfig.Level == "" {
		out.OutputConfig.LogConfig.Level = "info"
	}
	return nil
}

// Validate config
func validateConfig(cfg *RunConfig) error {
	if cfg == nil {
		return errors.New("configuration is nil")
	}
	// Validate database configuration
	if cfg.DbConfig == nil {
		return errors.New("database configuration is nil")
	}
	// Validate database driver type
	if strings.TrimSpace(cfg.DbConfig.Driver) == "" {
		return errors.New("database driver is empty")
	}
	// Validate database destination
	if strings.TrimSpace(cfg.DbConfig.Dsn) == "" {
		return errors.New("database destination (dsn) is empty")
	}

	if pool := cfg.DbConfig.ConnPoolCfg; pool != nil {
		if pool.MaxOpenConnections < 0 || pool.MaxIdleConnections < 0 || pool.ConnMaxIdleTime < 0 || pool.ConnMaxLifeTime < 0 {
			return errors.New("connection pool limits and durations cannot be negative")
		}
	}
	// Validate workflow
	if cfg.WorkflowConfig == nil {
		return errors.New("workflow is nil")
	}

	// Validate scenarios configuration list
	if len(cfg.WorkflowConfig.Scenarios) == 0 {
		return errors.New("non scenarios set for test")
	}

	for i, sc := range cfg.WorkflowConfig.Scenarios {
		if sc == nil {
			return fmt.Errorf("scenario %d is nil", i+1)
		}
		if err := validateScenario(sc); err != nil {
			return fmt.Errorf("scenario %d (%s): %w", i+1, sc.Name, err)
		}
	}
	return nil
}

func validateExecution(sc *ScenarioConfig) error {
	if sc == nil {
		return errors.New("scenario is nil")
	}
	if sc.Duration < 0 || sc.Iterations < 0 || sc.Pacing < 0 || sc.RampUp < 0 {
		return errors.New("duration, iterations, pacing and ramp_up cannot be negative")
	}
	dur := sc.Duration
	iter := sc.Iterations
	pacing := sc.Pacing
	if dur == 0 && iter == 0 {
		return fmt.Errorf("either duration: (%v) or iteration: (%d) must be set", dur, iter)
	}
	if dur > 0 && iter > 0 {
		return fmt.Errorf("duration: (%v) and iteration: (%d) are mutual exclusion - specify only one", dur, iter)
	}
	if dur > 0 && pacing > dur {
		return fmt.Errorf("pacing: (%v) cannot be more than test duration: (%v)", pacing, dur)
	}
	if sc.Threads <= 0 {
		return errors.New("threads count must be >= 1")
	}

	// Validate scenarios statement config
	if sc.StatementConfig == nil {
		return errors.New("statement is nil")
	}

	return nil
}

func validateScenario(sc *ScenarioConfig) error {
	if err := validateExecution(sc); err != nil {
		return err
	}
	stmt := sc.StatementConfig
	if stmt.Query != "" && stmt.PathToQuery != "" {
		return errors.New("query and path_to_query are mutually exclusive")
	}
	if strings.TrimSpace(stmt.Query) == "" && strings.TrimSpace(stmt.PathToQuery) == "" {
		return errors.New("query is empty")
	}
	return nil
}
