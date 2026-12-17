/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

type Scenario interface {
	Run(ctx context.Context) error
}

// Workflow orchestrates the execution of multiple scenarios and collects their metrics
type Workflow struct {
	plan   *ExecutionPlan
	logger *zerolog.Logger
}

func NewWorkflow(plan *ExecutionPlan, logger *zerolog.Logger) *Workflow {
	return &Workflow{
		plan:   plan,
		logger: logger,
	}
}

// Run returns a result once execution has started, even after cancellation or
// a failed scenario. Connection and preparation failures have no measurements.
func (w *Workflow) Run(ctx context.Context) (result *RunResult, runErr error) {
	client, err := NewSQLClient(ctx, &w.plan.db)
	if err != nil {
		return nil, fmt.Errorf("failed to get sql-client: %w", err)
	}
	defer func() { runErr = errors.Join(runErr, client.Close()) }()
	w.logger.Info().Str("driver", w.plan.db.Driver).Msg("Database connection established")

	scenarios, err := initScenarios(ctx, w.logger, w.plan.scenarios, client)
	if err != nil {
		return nil, err
	}
	defer func() { runErr = errors.Join(runErr, closeScenarios(scenarios)) }()

	return w.runScenarios(ctx, client, scenarios)
}

func (w *Workflow) runScenarios(ctx context.Context, client *SQLClient, scenarios []preparedScenario) (*RunResult, error) {
	g, runCtx := errgroup.WithContext(ctx)
	before := client.DB.Stats()
	start := time.Now()
	for _, sc := range scenarios {
		g.Go(func() error { return sc.runner.Run(runCtx) })
	}
	runErr := g.Wait()
	elapsed := time.Since(start)
	after := client.DB.Stats()
	result := newRunResult(&w.plan.db, scenarios)
	result.Pool = PoolStats{
		WaitCount:    after.WaitCount - before.WaitCount,
		WaitDuration: after.WaitDuration - before.WaitDuration,
	}
	var queries, failed int64
	for i, sc := range result.Scenarios {
		queries += sc.QueriesTotal
		failed += sc.ErrCount
		switch sc.Status {
		case statusEmpty:
			runErr = errors.Join(runErr, fmt.Errorf("scenario %d (%s): no queries executed", i+1, sc.Name))
		case statusFailed:
			runErr = errors.Join(runErr, fmt.Errorf("scenario %d (%s): all %d queries failed", i+1, sc.Name, sc.QueriesTotal))
		}
	}
	level := zerolog.InfoLevel
	if failed > 0 || runErr != nil {
		level = zerolog.WarnLevel
	}
	w.logger.WithLevel(level).Int64("queries", queries).Int64("errors", failed).Str("total_duration", elapsed.String()).Msg("Scenario execution finished")
	return result, runErr
}

// A prepared scenario owns its statement until all workers have stopped.
type preparedScenario struct {
	cfg       *ScenarioConfig
	runner    Scenario
	metric    *Metric
	statement *StatementExecutor
}

func closeScenarios(scenarios []preparedScenario) error {
	var err error
	for _, sc := range scenarios {
		err = errors.Join(err, sc.statement.Close())
	}
	return err
}

func initScenarios(ctx context.Context, logger *zerolog.Logger, plans []scenarioPlan, client *SQLClient) (_ []preparedScenario, initErr error) {
	scenarios := make([]preparedScenario, 0, len(plans))
	defer func() {
		if initErr != nil {
			initErr = errors.Join(initErr, closeScenarios(scenarios))
		}
	}()
	sharedID := NewSharedId()
	logger.Info().Int("scenarios_count", len(plans)).Msg("Initializing scenarios")
	for idx := range plans {
		plan := &plans[idx]
		cfg := &plan.cfg
		scLogger := logger.With().Str("scenario_name", cfg.Name).Int("scenario_id", idx).Logger()
		stmt, err := plan.statement.bind(ctx, client, cfg.Pacing, cfg.QueryTimeout)
		if err != nil {
			return nil, fmt.Errorf("scenario %d (%s): failed to create statement executor: %w", idx+1, cfg.Name, err)
		}
		// Register the statement before any subsequent initialization can fail.
		scenarios = append(scenarios, preparedScenario{cfg: cfg, statement: stmt})
		workers, err := InitThreads(cfg.Threads, sharedID, stmt, &scLogger)
		if err != nil {
			return nil, err
		}
		scLogger.Debug().Int("threads_initialized", len(workers)).Str("pacing", cfg.Pacing.String()).Msg("Threads initialized successfully")
		m, err := NewMetric()
		if err != nil {
			return nil, err
		}
		scenarios[idx].metric = m
		if cfg.Duration > 0 {
			scenarios[idx].runner = NewScenarioDur(&scLogger, cfg, workers, m)
		} else {
			scenarios[idx].runner = NewScenarioIter(&scLogger, cfg, workers, m)
		}
	}
	return scenarios, nil
}

type StatementExecutor struct {
	Query      string
	Fn         ExecFunc
	Pacing     time.Duration
	stmtClient *PreparedStatement
}

func (stmtExec *StatementExecutor) Close() error {
	if stmtExec.stmtClient != nil {
		return stmtExec.stmtClient.Close()
	}
	return nil
}

type ExecFunc func(ctx context.Context) *QueryResult

// bind creates resources local to this run. The plan already contains the
// resolved SQL and generator functions. Values are generated on each attempt.
func (s statementPlan) bind(ctx context.Context, client *SQLClient, pacing, queryTimeout time.Duration) (*StatementExecutor, error) {
	executor := &StatementExecutor{Query: s.query, Pacing: pacing}
	execute := client.QueryContext
	if s.kind == "exec" {
		execute = client.ExecContext
	}
	if len(s.generators) > 0 {
		stmt, err := client.Prepare(ctx, s.query)
		if err != nil {
			return nil, err
		}
		executor.stmtClient = stmt
		execute = stmt.StmtQueryContext
		if s.kind == "exec" {
			execute = stmt.StmtExecContext
		}
	}

	// Only the database call (including waiting for a connection and draining
	// rows) is subject to the query deadline. Each attempt owns its timer.
	executor.Fn = func(ctx context.Context) *QueryResult {
		var args []any
		if len(s.generators) > 0 {
			args = getArgs(s.generators)
		}
		if queryTimeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = withQueryDeadline(ctx, time.Now().Add(queryTimeout))
			defer cancel()
		}
		return execute(ctx, s.query, args...)
	}
	return executor, nil
}

// Give an equal deadline to the parent. Creating a second timer for the
// same instant would let timer scheduling decide which cause gets recorded.
func withQueryDeadline(parent context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if limit, ok := parent.Deadline(); ok && !deadline.Before(limit) {
		return context.WithCancel(parent)
	}
	return context.WithDeadlineCause(parent, deadline, errQueryTimeout)
}

// Get list of values for SQL query from functions
func getArgs(generators []GeneratorFunc) []any {
	args := make([]any, len(generators))
	for idx, fn := range generators {
		args[idx] = fn()
	}
	return args
}
