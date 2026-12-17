/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"database/sql"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/rs/zerolog"
)

// ExecutionPlan holds locally validated inputs. No database connections,
// prepared statements, log files or worker state are shared between runs.
type ExecutionPlan struct {
	db        DbConfig
	scenarios []scenarioPlan
	output    *OutputConfig
	logLevel  zerolog.Level
}

type scenarioPlan struct {
	cfg       ScenarioConfig
	statement statementPlan
	attempts  int64 // Only known for iteration-based scenarios.
}

type statementPlan struct {
	query      string
	kind       string
	generators []GeneratorFunc
}

// LoadExecutionPlan is the common entry point for -run and -validate.
func LoadExecutionPlan(path string) (*ExecutionPlan, error) {
	var cfg RunConfig
	if err := readConfigFile(path, &cfg); err != nil {
		return nil, err
	}
	return buildExecutionPlan(&cfg, filepath.Dir(path))
}

func buildExecutionPlan(cfg *RunConfig, baseDir string) (*ExecutionPlan, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	if !slices.Contains(sql.Drivers(), cfg.DbConfig.Driver) {
		return nil, fmt.Errorf("db.driver: unknown database driver %q (expected postgres or mysql)", cfg.DbConfig.Driver)
	}
	level, err := parseLogLevel(cfg.OutputConfig)
	if err != nil {
		return nil, err
	}
	plan := &ExecutionPlan{
		db:        *cfg.DbConfig,
		output:    cfg.OutputConfig.clone(),
		logLevel:  level,
		scenarios: make([]scenarioPlan, len(cfg.WorkflowConfig.Scenarios)),
	}
	if plan.db.ConnPoolCfg != nil {
		pool := *plan.db.ConnPoolCfg
		plan.db.ConnPoolCfg = &pool
	}
	for i, sc := range cfg.WorkflowConfig.Scenarios {
		if sc.Iterations > 0 && int64(sc.Threads) > math.MaxInt64/int64(sc.Iterations) {
			return nil, fmt.Errorf("scenario %d (%s): threads * iterations exceeds the maximum attempt count (%d)", i+1, sc.Name, int64(math.MaxInt64))
		}
		attempts := int64(sc.Threads) * int64(sc.Iterations)
		if err := sc.Thresholds.validate(attempts); err != nil {
			return nil, fmt.Errorf("scenario %d (%s): thresholds.%w", i+1, sc.Name, err)
		}
		stmt := *sc.StatementConfig
		statement, err := compileStatement(&stmt, baseDir)
		if err != nil {
			return nil, fmt.Errorf("scenario %d (%s): %w", i+1, sc.Name, err)
		}
		sp := &plan.scenarios[i]
		sp.cfg = *sc
		sp.cfg.Thresholds = sc.Thresholds.clone()
		sp.cfg.StatementConfig = &stmt
		sp.statement = statement
		sp.attempts = attempts
	}
	return plan, nil
}

func compileStatement(stmt *StatementConfig, baseDir string) (statementPlan, error) {
	query := stmt.Query
	source := "statement.query"
	if stmt.PathToQuery != "" {
		source = "statement.path_to_query"
		path := stmt.PathToQuery
		if !filepath.IsAbs(path) {
			path = filepath.Join(baseDir, path)
		}
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return statementPlan{}, fmt.Errorf("%s: %w", source, err)
		}
		query = string(data)
	}
	if strings.TrimSpace(query) == "" {
		return statementPlan{}, fmt.Errorf("%s: query is empty", source)
	}
	kind := DetectQueryType(query)
	if kind == "unknown" {
		return statementPlan{}, fmt.Errorf("%s: unknown query type, expected a supported SQL statement", source)
	}
	var generators []GeneratorFunc
	if stmt.Args != "" {
		var err error
		generators, err = GetGenerators(stmt.Args)
		if err != nil {
			return statementPlan{}, fmt.Errorf("statement.args: %w", err)
		}
	}
	return statementPlan{query: query, kind: kind, generators: generators}, nil
}

func (p *ExecutionPlan) ScenarioCount() int { return len(p.scenarios) }

// OutputConfig returns a copy so changing a destination cannot affect another run.
func (p *ExecutionPlan) OutputConfig() *OutputConfig { return p.output.clone() }

// Summary deliberately excludes the DSN, SQL, paths and argument values.
func (p *ExecutionPlan) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Configuration valid (offline)\nDriver: %s\nScenarios: %d\n", p.db.Driver, p.ScenarioCount())
	for i, sp := range p.scenarios {
		sc := sp.cfg
		fmt.Fprintf(&b, "  %d. %q  threads=%d", i+1, sc.Name, sc.Threads)
		if sc.Duration > 0 {
			fmt.Fprintf(&b, "  duration=%s", sc.Duration)
		} else {
			fmt.Fprintf(&b, "  iterations=%d per thread  planned_attempts=%d", sc.Iterations, sp.attempts)
		}
		fmt.Fprintf(&b, "  pacing=%s  ramp_up=%s  query_timeout=%s  operation=%s  prepared=%t\n", sc.Pacing, sc.RampUp, sc.QueryTimeout, sp.statement.kind, len(sp.statement.generators) > 0)
		if limits := sc.Thresholds.summary(); limits != "" {
			fmt.Fprintf(&b, "     thresholds: %s\n", limits)
		}
	}
	return b.String()
}
